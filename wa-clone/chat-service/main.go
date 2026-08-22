package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// =====================
// MODELS
// =====================

type Message struct {
	ID         string     `gorm:"primaryKey;size:255" json:"id"`
	SenderID   string     `gorm:"size:255;not null;index" json:"sender_id"`
	ReceiverID string     `gorm:"size:255;index" json:"receiver_id"` // kosong kalau group
	GroupID    string     `gorm:"size:255;index" json:"group_id"`    // kosong kalau 1:1
	Content    string     `gorm:"type:text" json:"content"`
	MediaURL   string     `gorm:"size:255" json:"media_url"`
	Status     string     `gorm:"size:20;default:'sent'" json:"status"` // ringkasan status utk 1:1 (dipertahankan utk backward-compat)
	CreatedAt  time.Time  `gorm:"index" json:"created_at"`              // FIFO ordering
	DeletedAt  *time.Time `gorm:"index" json:"-"`                       // GDPR soft delete
}

type Group struct {
	ID        string    `gorm:"primaryKey;size:255" json:"id"`
	Name      string    `gorm:"size:100;not null" json:"name"`
	CreatorID string    `gorm:"size:255;not null" json:"creator_id"`
	CreatedAt time.Time `json:"created_at"`
}

type GroupMember struct {
	GroupID  string    `gorm:"primaryKey;size:255" json:"group_id"`
	UserID   string    `gorm:"primaryKey;size:255" json:"user_id"`
	JoinedAt time.Time `json:"joined_at"`
}

// MessageStatus tracks delivery/read state PER RECIPIENT.
// This fixes the group-chat gap where a single Message.Status field
// couldn't represent "read by some members but not others".
type MessageStatus struct {
	MessageID string    `gorm:"primaryKey;size:255" json:"message_id"`
	UserID    string    `gorm:"primaryKey;size:255" json:"user_id"` // the recipient this row is about
	Status    string    `gorm:"size:20;default:'sent'" json:"status"` // sent, delivered, read
	UpdatedAt time.Time `json:"updated_at"`
}

// QueuedMessage is the payload published to RabbitMQ for reliable async delivery.
type QueuedMessage struct {
	MessageID  string   `json:"message_id"`
	SenderID   string   `json:"sender_id"`
	ReceiverID string   `json:"receiver_id,omitempty"`
	GroupID    string   `json:"group_id,omitempty"`
	Recipients []string `json:"recipients"` // resolved fan-out list (1 for 1:1, N for group)
}

// =====================
// WEBSOCKET HUB
// =====================

type Client struct {
	UserID string
	Conn   *websocket.Conn
	mu     sync.Mutex
}

var (
	clients   = make(map[string]*Client) // userID → client
	clientsMu sync.RWMutex
	upgrader  = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
)

func sendToUser(userID string, msg interface{}) bool {
	clientsMu.RLock()
	client, ok := clients[userID]
	clientsMu.RUnlock()
	if !ok {
		return false
	}
	data, _ := json.Marshal(msg)
	client.mu.Lock()
	err := client.Conn.WriteMessage(websocket.TextMessage, data)
	client.mu.Unlock()
	return err == nil
}

// =====================
// GLOBAL VARS
// =====================

const messageQueueName = "chat.messages"

var (
	db         *gorm.DB
	rabbitConn *amqp.Connection
	rabbitCh   *amqp.Channel
	jwtSecret  []byte
	logger     *zap.Logger
)

type Claims struct {
	UserID string `json:"user_id"`
	jwt.RegisteredClaims
}

// =====================
// PROMETHEUS METRICS
// =====================

var (
	httpRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "chat_service_http_requests_total",
			Help: "Total number of HTTP requests processed, labeled by method, path, and status.",
		},
		[]string{"method", "path", "status"},
	)
	httpRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "chat_service_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method", "path"},
	)
	wsConnectionsGauge = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "chat_service_ws_connections",
			Help: "Number of currently active WebSocket connections.",
		},
	)
	messagesSentTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "chat_service_messages_sent_total",
			Help: "Total number of chat messages sent, labeled by type (direct/group).",
		},
		[]string{"type"},
	)
	messagesDeliveredTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "chat_service_messages_delivered_total",
			Help: "Total number of message deliveries confirmed via the queue consumer.",
		},
		[]string{"result"}, // delivered_live | queued_offline | failed
	)
	messagesRetainedDeleted = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "chat_service_retention_deleted_total",
			Help: "Total number of messages hard-deleted by the 30-day retention job.",
		},
	)
)

func metricsMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		duration := time.Since(start).Seconds()
		path := c.FullPath()
		if path == "" {
			path = "unmatched"
		}
		status := fmt.Sprintf("%d", c.Writer.Status())
		httpRequestsTotal.WithLabelValues(c.Request.Method, path, status).Inc()
		httpRequestDuration.WithLabelValues(c.Request.Method, path).Observe(duration)
	}
}

// =====================
// LOGGING MIDDLEWARE
// =====================

func loggingMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		logger.Info("http_request",
			zap.String("method", c.Request.Method),
			zap.String("path", c.Request.URL.Path),
			zap.Int("status", c.Writer.Status()),
			zap.Duration("latency", time.Since(start)),
			zap.String("client_ip", c.ClientIP()),
		)
	}
}

// =====================
// SETUP
// =====================

func setupLogger() {
	var err error
	if os.Getenv("ENV") == "production" {
		logger, err = zap.NewProduction()
	} else {
		logger, err = zap.NewDevelopment()
	}
	if err != nil {
		panic("failed to init logger: " + err.Error())
	}
	zap.ReplaceGlobals(logger)
}

func setupSecrets() {
	secret := os.Getenv("JWT_SECRET")
	if secret == "" {
		// Dev fallback only. In docker-compose, JWT_SECRET must be identical
		// across user-service and chat-service or tokens won't validate cross-service.
		secret = "wa-clone-secret"
		logger.Warn("JWT_SECRET not set, using insecure dev default - do not use in production")
	}
	jwtSecret = []byte(secret)
}

func setupDB() {
	dsn := fmt.Sprintf(
		"host=%s user=%s password=%s dbname=%s port=%s sslmode=disable",
		os.Getenv("DB_HOST"), os.Getenv("DB_USER"),
		os.Getenv("DB_PASSWORD"), os.Getenv("DB_NAME"), os.Getenv("DB_PORT"),
	)
	var err error
	db, err = gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		logger.Fatal("failed to connect db", zap.Error(err))
	}
	db.AutoMigrate(&Message{}, &Group{}, &GroupMember{}, &MessageStatus{})

	// index untuk FIFO ordering & 30-day retention query
	db.Exec("CREATE INDEX IF NOT EXISTS idx_messages_created_at ON messages(created_at)")
	logger.Info("Chat Service DB connected")
}

func setupRabbitMQ() {
	var err error
	rabbitConn, err = amqp.Dial(os.Getenv("RABBITMQ_URL"))
	if err != nil {
		logger.Fatal("failed to connect RabbitMQ", zap.Error(err))
	}
	rabbitCh, err = rabbitConn.Channel()
	if err != nil {
		logger.Fatal("failed to open channel", zap.Error(err))
	}
	// durable queue: survives broker restart, combined with persistent
	// messages below this gives at-least-once delivery.
	_, err = rabbitCh.QueueDeclare(messageQueueName, true, false, false, false, nil)
	if err != nil {
		logger.Fatal("failed to declare queue", zap.Error(err))
	}
	// process a bounded number of unacked messages per consumer instance so
	// a crash mid-delivery doesn't drop a huge in-flight backlog
	if err := rabbitCh.Qos(10, 0, false); err != nil {
		logger.Fatal("failed to set QoS", zap.Error(err))
	}
	logger.Info("RabbitMQ connected", zap.String("queue", messageQueueName))
}

// publishMessage puts a delivery job on the queue. The HTTP handler returns
// as soon as this succeeds (message is durably persisted in Postgres +
// queued), decoupling "message accepted" from "message delivered".
func publishMessage(qm QueuedMessage) error {
	body, err := json.Marshal(qm)
	if err != nil {
		return err
	}
	return rabbitCh.Publish("", messageQueueName, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
}

// startMessageConsumer runs the delivery worker: consumes queued jobs,
// attempts live WebSocket delivery, updates per-recipient status, and only
// acks once the DB update succeeds. On failure/crash the message is
// requeued (Nack + requeue=true) instead of lost - this is what actually
// backs the "99.9% message delivery" reliability requirement.
func startMessageConsumer() {
	msgs, err := rabbitCh.Consume(messageQueueName, "", false, false, false, false, nil)
	if err != nil {
		logger.Fatal("failed to register consumer", zap.Error(err))
	}
	go func() {
		for d := range msgs {
			var qm QueuedMessage
			if err := json.Unmarshal(d.Body, &qm); err != nil {
				logger.Error("bad queue payload, dropping", zap.Error(err))
				d.Nack(false, false) // malformed, don't requeue forever
				continue
			}
			ok := deliverQueuedMessage(qm)
			if ok {
				d.Ack(false)
			} else {
				time.Sleep(200 * time.Millisecond) // avoid a hot retry loop
				d.Nack(false, true)
			}
		}
	}()
	logger.Info("message delivery consumer started")
}

func deliverQueuedMessage(qm QueuedMessage) bool {
	allOK := true
	for _, recipientID := range qm.Recipients {
		status := "sent"
		delivered := sendToUser(recipientID, gin.H{
			"type":       deliveryEventType(qm),
			"message_id": qm.MessageID,
		})
		if delivered {
			status = "delivered"
			messagesDeliveredTotal.WithLabelValues("delivered_live").Inc()
		} else {
			messagesDeliveredTotal.WithLabelValues("queued_offline").Inc()
		}
		res := db.Model(&MessageStatus{}).
			Where("message_id = ? AND user_id = ?", qm.MessageID, recipientID).
			Update("status", status)
		if res.Error != nil {
			logger.Error("failed to update message status, will retry",
				zap.String("message_id", qm.MessageID), zap.String("user_id", recipientID), zap.Error(res.Error))
			messagesDeliveredTotal.WithLabelValues("failed").Inc()
			allOK = false
		}
	}
	return allOK
}

func deliveryEventType(qm QueuedMessage) string {
	if qm.GroupID != "" {
		return "new_group_message"
	}
	return "new_message"
}

// startRetentionJob hard-deletes messages older than 30 days on a daily
// tick, enforcing the "30-day message history" retention requirement
// instead of only filtering them out at query time.
func startRetentionJob() {
	ticker := time.NewTicker(24 * time.Hour)
	go func() {
		runRetentionSweep() // also run once at startup
		for range ticker.C {
			runRetentionSweep()
		}
	}()
}

func runRetentionSweep() {
	cutoff := time.Now().AddDate(0, 0, -30)
	res := db.Unscoped().Where("created_at < ?", cutoff).Delete(&Message{})
	if res.Error != nil {
		logger.Error("retention sweep failed", zap.Error(res.Error))
		return
	}
	if res.RowsAffected > 0 {
		messagesRetainedDeleted.Add(float64(res.RowsAffected))
		logger.Info("retention sweep completed", zap.Int64("deleted", res.RowsAffected))
	}
}

// =====================
// WEBSOCKET HANDLER
// =====================

func wsHandler(c *gin.Context) {
	tokenStr := c.Query("token")
	claims := &Claims{}
	token, err := jwt.ParseWithClaims(tokenStr, claims, func(t *jwt.Token) (interface{}, error) {
		return jwtSecret, nil
	})
	if err != nil || !token.Valid {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "Unauthorized"})
		return
	}

	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		logger.Error("websocket upgrade error", zap.Error(err))
		return
	}

	client := &Client{UserID: claims.UserID, Conn: conn}
	clientsMu.Lock()
	clients[claims.UserID] = client
	clientsMu.Unlock()
	wsConnectionsGauge.Inc()

	logger.Info("user connected via websocket", zap.String("user_id", claims.UserID))

	defer func() {
		clientsMu.Lock()
		delete(clients, claims.UserID)
		clientsMu.Unlock()
		conn.Close()
		wsConnectionsGauge.Dec()
		logger.Info("user disconnected", zap.String("user_id", claims.UserID))
	}()

	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			break
		}
	}
}

// =====================
// MIDDLEWARE
// =====================

func authMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		authHeader := c.GetHeader("Authorization")
		if authHeader == "" || len(authHeader) < 8 {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Unauthorized"})
			c.Abort()
			return
		}
		tokenStr := authHeader[7:]
		claims := &Claims{}
		token, err := jwt.ParseWithClaims(tokenStr, claims, func(t *jwt.Token) (interface{}, error) {
			return jwtSecret, nil
		})
		if err != nil || !token.Valid {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Unauthorized"})
			c.Abort()
			return
		}
		c.Set("userID", claims.UserID)
		c.Next()
	}
}

// =====================
// HANDLERS
// =====================

// POST /messages → kirim pesan 1:1
func sendMessageHandler(c *gin.Context) {
	senderID, _ := c.Get("userID")
	var body struct {
		ReceiverID string `json:"receiver_id" binding:"required"`
		Content    string `json:"content"`
		MediaURL   string `json:"media_url"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Bad Request"})
		return
	}

	msg := Message{
		ID:         uuid.New().String(),
		SenderID:   senderID.(string),
		ReceiverID: body.ReceiverID,
		Content:    body.Content,
		MediaURL:   body.MediaURL,
		Status:     "sent",
		CreatedAt:  time.Now(),
	}

	err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(&msg).Error; err != nil {
			return err
		}
		return tx.Create(&MessageStatus{MessageID: msg.ID, UserID: body.ReceiverID, Status: "sent", UpdatedAt: time.Now()}).Error
	})
	if err != nil {
		logger.Error("failed to persist message", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to send message"})
		return
	}
	messagesSentTotal.WithLabelValues("direct").Inc()

	if err := publishMessage(QueuedMessage{
		MessageID:  msg.ID,
		SenderID:   msg.SenderID,
		ReceiverID: msg.ReceiverID,
		Recipients: []string{msg.ReceiverID},
	}); err != nil {
		// Message is already durably saved in Postgres; a publish failure
		// only delays delivery, it does not lose the message. Log loudly.
		logger.Error("failed to publish to queue, message saved but delivery delayed", zap.String("message_id", msg.ID), zap.Error(err))
	}

	logger.Info("message accepted", zap.String("message_id", msg.ID), zap.String("sender_id", msg.SenderID), zap.String("receiver_id", msg.ReceiverID))
	c.JSON(http.StatusOK, msg)
}

// POST /groups/:id/messages → kirim pesan ke group
func sendGroupMessageHandler(c *gin.Context) {
	senderID, _ := c.Get("userID")
	groupID := c.Param("id")

	var body struct {
		Content  string `json:"content"`
		MediaURL string `json:"media_url"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Bad Request"})
		return
	}

	var members []GroupMember
	db.Where("group_id = ?", groupID).Find(&members)
	if len(members) == 0 {
		c.JSON(http.StatusNotFound, gin.H{"error": "Group not found or has no members"})
		return
	}

	msg := Message{
		ID:        uuid.New().String(),
		SenderID:  senderID.(string),
		GroupID:   groupID,
		Content:   body.Content,
		MediaURL:  body.MediaURL,
		Status:    "sent",
		CreatedAt: time.Now(),
	}

	var recipients []string
	err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(&msg).Error; err != nil {
			return err
		}
		for _, m := range members {
			if m.UserID == senderID.(string) {
				continue
			}
			recipients = append(recipients, m.UserID)
			if err := tx.Create(&MessageStatus{MessageID: msg.ID, UserID: m.UserID, Status: "sent", UpdatedAt: time.Now()}).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		logger.Error("failed to persist group message", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to send message"})
		return
	}
	messagesSentTotal.WithLabelValues("group").Inc()

	if err := publishMessage(QueuedMessage{
		MessageID:  msg.ID,
		SenderID:   msg.SenderID,
		GroupID:    msg.GroupID,
		Recipients: recipients,
	}); err != nil {
		logger.Error("failed to publish group message to queue, saved but delivery delayed", zap.String("message_id", msg.ID), zap.Error(err))
	}

	logger.Info("group message accepted", zap.String("message_id", msg.ID), zap.String("group_id", groupID), zap.String("sender_id", msg.SenderID), zap.Int("recipients", len(recipients)))
	c.JSON(http.StatusOK, msg)
}

// GET /messages/history/:userID → ambil history 1:1 (30 hari, FIFO)
func getMessagesHandler(c *gin.Context) {
	myID, _ := c.Get("userID")
	otherID := c.Param("userID")

	thirtyDaysAgo := time.Now().AddDate(0, 0, -30)
	var messages []Message
	db.Where(
		"deleted_at IS NULL AND created_at >= ? AND ((sender_id = ? AND receiver_id = ?) OR (sender_id = ? AND receiver_id = ?))",
		thirtyDaysAgo, myID, otherID, otherID, myID,
	).Order("created_at ASC"). // FIFO
		Find(&messages)

	c.JSON(http.StatusOK, messages)
}

// PUT /messages/:id/read → tandai dibaca OLEH USER YANG SEDANG LOGIN.
// Ini per-recipient, jadi di group chat, status "read" ga nge-overwrite
// status member lain.
func readMessageHandler(c *gin.Context) {
	msgID := c.Param("id")
	userID, _ := c.Get("userID")

	var msg Message
	if err := db.First(&msg, "id = ?", msgID).Error; err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "Not found"})
		return
	}

	res := db.Model(&MessageStatus{}).
		Where("message_id = ? AND user_id = ?", msgID, userID).
		Updates(map[string]interface{}{"status": "read", "updated_at": time.Now()})
	if res.Error != nil || res.RowsAffected == 0 {
		c.JSON(http.StatusNotFound, gin.H{"error": "No status record for this user on this message"})
		return
	}

	// keep the legacy summary field in sync for 1:1 chats
	if msg.ReceiverID == userID.(string) {
		db.Model(&msg).Update("status", "read")
	}

	sendToUser(msg.SenderID, gin.H{
		"type":       "message_read",
		"message_id": msgID,
		"read_by":    userID,
	})

	c.JSON(http.StatusOK, gin.H{"message": "Marked as read"})
}

// GET /messages/:id/status → lihat status per-recipient (berguna utk read
// receipts di group chat, dan sebagai bukti test delivery/read tracking).
func messageStatusHandler(c *gin.Context) {
	msgID := c.Param("id")
	var statuses []MessageStatus
	if err := db.Where("message_id = ?", msgID).Find(&statuses).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to fetch status"})
		return
	}
	c.JSON(http.StatusOK, statuses)
}

// DELETE /messages/:id → GDPR soft delete
func deleteMessageHandler(c *gin.Context) {
	msgID := c.Param("id")
	userID, _ := c.Get("userID")
	now := time.Now()
	db.Model(&Message{}).Where("id = ? AND sender_id = ?", msgID, userID).Update("deleted_at", now)
	logger.Info("message deleted (GDPR)", zap.String("message_id", msgID), zap.String("user_id", userID.(string)))
	c.JSON(http.StatusOK, gin.H{"message": "Message deleted"})
}

// POST /groups → buat group
func createGroupHandler(c *gin.Context) {
	creatorID, _ := c.Get("userID")
	var body struct {
		Name    string   `json:"name" binding:"required"`
		Members []string `json:"members"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Bad Request"})
		return
	}

	group := Group{
		ID:        uuid.New().String(),
		Name:      body.Name,
		CreatorID: creatorID.(string),
	}
	db.Create(&group)

	allMembers := append(body.Members, creatorID.(string))
	for _, memberID := range allMembers {
		db.Create(&GroupMember{GroupID: group.ID, UserID: memberID, JoinedAt: time.Now()})
	}

	logger.Info("group created", zap.String("group_id", group.ID), zap.String("creator_id", group.CreatorID))
	c.JSON(http.StatusCreated, group)
}

// POST /groups/:id/members → tambah member
func addMemberHandler(c *gin.Context) {
	groupID := c.Param("id")
	var body struct {
		UserID string `json:"user_id" binding:"required"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Bad Request"})
		return
	}
	db.Create(&GroupMember{GroupID: groupID, UserID: body.UserID, JoinedAt: time.Now()})
	logger.Info("member added to group", zap.String("group_id", groupID), zap.String("user_id", body.UserID))
	c.JSON(http.StatusOK, gin.H{"message": "Member added"})
}

// GET /healthz → liveness/readiness probe, checks DB + RabbitMQ
func healthzHandler(c *gin.Context) {
	sqlDB, err := db.DB()
	if err != nil || sqlDB.Ping() != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "db_unreachable"})
		return
	}
	if rabbitConn == nil || rabbitConn.IsClosed() {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "rabbitmq_unreachable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// =====================
// MAIN
// =====================

func main() {
	godotenv.Load()
	setupLogger()
	defer logger.Sync()

	setupSecrets()
	setupDB()
	setupRabbitMQ()
	startMessageConsumer()
	startRetentionJob()

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(loggingMiddleware())
	r.Use(metricsMiddleware())

	r.GET("/metrics", gin.WrapH(promhttp.Handler()))
	r.GET("/healthz", healthzHandler)

	r.GET("/ws", wsHandler)

	protected := r.Group("/")
	protected.Use(authMiddleware())
	{
		protected.POST("/messages", sendMessageHandler)
		protected.GET("/messages/history/:userID", getMessagesHandler)
		protected.PUT("/messages/:id/read", readMessageHandler)
		protected.GET("/messages/:id/status", messageStatusHandler)
		protected.DELETE("/messages/:id", deleteMessageHandler)
		protected.POST("/groups", createGroupHandler)
		protected.POST("/groups/:id/messages", sendGroupMessageHandler)
		protected.POST("/groups/:id/members", addMemberHandler)
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8082"
	}
	logger.Info("Chat Service starting", zap.String("port", port))
	r.Run(":" + port)
}
