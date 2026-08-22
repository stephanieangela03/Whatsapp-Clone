package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/joho/godotenv"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"golang.org/x/crypto/bcrypt"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// =====================
// MODELS
// =====================

type User struct {
	ID        string     `gorm:"primaryKey;size:255" json:"id"`
	Name      string     `gorm:"size:100;not null" json:"name"`
	Username  string     `gorm:"size:100;not null;uniqueIndex" json:"username"`
	Phone     string     `gorm:"size:20;uniqueIndex" json:"phone"`
	Password  string     `gorm:"not null" json:"-"`
	Bio       string     `gorm:"size:255" json:"bio"`
	AvatarURL string     `gorm:"size:255" json:"avatar_url"`
	CreatedAt time.Time  `json:"created_at"`
	DeletedAt *time.Time `gorm:"index" json:"-"` // GDPR soft delete
}

// =====================
// GLOBAL VARS
// =====================

var (
	db        *gorm.DB
	rdb       *redis.Client
	ctx       = context.Background()
	jwtSecret []byte
	logger    *zap.Logger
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
			Name: "user_service_http_requests_total",
			Help: "Total number of HTTP requests processed, labeled by method, path, and status.",
		},
		[]string{"method", "path", "status"},
	)
	httpRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "user_service_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method", "path"},
	)
	onlineUsersGauge = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "user_service_online_users",
			Help: "Approximate number of currently online users (best-effort, updated on presence writes).",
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
		// Dev fallback only. Must match chat-service's JWT_SECRET or tokens
		// issued here won't validate over there.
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
	db.AutoMigrate(&User{})
	logger.Info("User Service DB connected")
}

func setupRedis() {
	rdb = redis.NewClient(&redis.Options{
		Addr: os.Getenv("REDIS_ADDR"),
	})
	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Fatal("failed to connect redis", zap.Error(err))
	}
	logger.Info("Redis connected")
}

// =====================
// HELPERS
// =====================

func generateToken(userID string) (string, error) {
	claims := Claims{
		UserID: userID,
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(24 * time.Hour)),
		},
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString(jwtSecret)
}

func setOnline(userID string) {
	rdb.Set(ctx, "online:"+userID, "1", 5*time.Minute)
	rdb.Set(ctx, "lastseen:"+userID, time.Now().Format(time.RFC3339), 0)
	refreshOnlineGauge()
}

func setOffline(userID string) {
	rdb.Del(ctx, "online:"+userID)
	rdb.Set(ctx, "lastseen:"+userID, time.Now().Format(time.RFC3339), 0)
	refreshOnlineGauge()
}

func refreshOnlineGauge() {
	// best-effort count of "online:*" keys; fine for demo/monitoring purposes
	keys, err := rdb.Keys(ctx, "online:*").Result()
	if err != nil {
		return
	}
	onlineUsersGauge.Set(float64(len(keys)))
}

// =====================
// MIDDLEWARE
// =====================

func authMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		authHeader := c.GetHeader("Authorization")
		if authHeader == "" || !strings.HasPrefix(authHeader, "Bearer ") {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Unauthorized"})
			c.Abort()
			return
		}
		tokenStr := strings.TrimPrefix(authHeader, "Bearer ")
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
		// update online status setiap request
		setOnline(claims.UserID)
		c.Next()
	}
}

// =====================
// HANDLERS
// =====================

// POST /auth/register
func registerHandler(c *gin.Context) {
	var body struct {
		Name     string `json:"name" binding:"required"`
		Username string `json:"username" binding:"required"`
		Phone    string `json:"phone" binding:"required"`
		Password string `json:"password" binding:"required"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Bad Request"})
		return
	}
	hashed, _ := bcrypt.GenerateFromPassword([]byte(body.Password), 10)
	user := User{
		ID:       uuid.New().String(),
		Name:     body.Name,
		Username: body.Username,
		Phone:    body.Phone,
		Password: string(hashed),
	}
	if err := db.Create(&user).Error; err != nil {
		logger.Warn("register failed - conflict", zap.String("username", body.Username), zap.Error(err))
		c.JSON(http.StatusConflict, gin.H{"error": "Username or phone already exists"})
		return
	}
	logger.Info("user registered", zap.String("user_id", user.ID), zap.String("username", user.Username))
	c.JSON(http.StatusCreated, gin.H{"id": user.ID, "name": user.Name, "username": user.Username})
}

// POST /auth/login
func loginHandler(c *gin.Context) {
	var body struct {
		Username string `json:"username" binding:"required"`
		Password string `json:"password" binding:"required"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Bad Request"})
		return
	}
	var user User
	if err := db.Where("username = ? AND deleted_at IS NULL", body.Username).First(&user).Error; err != nil {
		logger.Warn("login failed - user not found", zap.String("username", body.Username))
		c.JSON(http.StatusUnauthorized, gin.H{"error": "Unauthorized"})
		return
	}
	if err := bcrypt.CompareHashAndPassword([]byte(user.Password), []byte(body.Password)); err != nil {
		logger.Warn("login failed - bad password", zap.String("username", body.Username))
		c.JSON(http.StatusUnauthorized, gin.H{"error": "Unauthorized"})
		return
	}
	token, _ := generateToken(user.ID)
	setOnline(user.ID)
	logger.Info("user logged in", zap.String("user_id", user.ID))
	c.JSON(http.StatusOK, gin.H{"accessToken": token})
}

// POST /auth/logout
func logoutHandler(c *gin.Context) {
	userID, _ := c.Get("userID")
	setOffline(userID.(string))
	logger.Info("user logged out", zap.String("user_id", userID.(string)))
	c.JSON(http.StatusOK, gin.H{"message": "Logged out"})
}

// GET /users/:id
func getUserHandler(c *gin.Context) {
	userID := c.Param("id")
	var user User
	if err := db.Where("id = ? AND deleted_at IS NULL", userID).First(&user).Error; err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "User not found"})
		return
	}

	// cek online status dari Redis
	onlineVal, _ := rdb.Get(ctx, "online:"+userID).Result()
	lastSeen, _ := rdb.Get(ctx, "lastseen:"+userID).Result()

	c.JSON(http.StatusOK, gin.H{
		"id":        user.ID,
		"name":      user.Name,
		"username":  user.Username,
		"bio":       user.Bio,
		"avatar":    user.AvatarURL,
		"is_online": onlineVal == "1",
		"last_seen": lastSeen,
	})
}

// PUT /users/me
func updateProfileHandler(c *gin.Context) {
	userID, _ := c.Get("userID")
	var body struct {
		Name      string `json:"name"`
		Bio       string `json:"bio"`
		AvatarURL string `json:"avatar_url"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Bad Request"})
		return
	}
	db.Model(&User{}).Where("id = ?", userID).Updates(map[string]interface{}{
		"name":       body.Name,
		"bio":        body.Bio,
		"avatar_url": body.AvatarURL,
	})
	logger.Info("profile updated", zap.String("user_id", userID.(string)))
	c.JSON(http.StatusOK, gin.H{"message": "Profile updated"})
}

// DELETE /users/me → GDPR soft delete
func deleteAccountHandler(c *gin.Context) {
	userID, _ := c.Get("userID")
	now := time.Now()
	db.Model(&User{}).Where("id = ?", userID).Update("deleted_at", now)
	setOffline(userID.(string))
	logger.Info("account deleted (GDPR)", zap.String("user_id", userID.(string)))
	c.JSON(http.StatusOK, gin.H{"message": "Account deleted"})
}

// GET /users/:id/presence
func presenceHandler(c *gin.Context) {
	userID := c.Param("id")
	onlineVal, _ := rdb.Get(ctx, "online:"+userID).Result()
	lastSeen, _ := rdb.Get(ctx, "lastseen:"+userID).Result()
	c.JSON(http.StatusOK, gin.H{
		"user_id":   userID,
		"is_online": onlineVal == "1",
		"last_seen": lastSeen,
	})
}

// GET /healthz → basic liveness/readiness probe (useful for monitoring stack)
func healthzHandler(c *gin.Context) {
	sqlDB, err := db.DB()
	if err != nil || sqlDB.Ping() != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "db_unreachable"})
		return
	}
	if err := rdb.Ping(ctx).Err(); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "redis_unreachable"})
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
	setupRedis()

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(loggingMiddleware())
	r.Use(metricsMiddleware())

	// monitoring & health endpoints
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))
	r.GET("/healthz", healthzHandler)

	r.POST("/auth/register", registerHandler)
	r.POST("/auth/login", loginHandler)

	protected := r.Group("/")
	protected.Use(authMiddleware())
	{
		protected.POST("/auth/logout", logoutHandler)
		protected.GET("/users/:id", getUserHandler)
		protected.PUT("/users/me", updateProfileHandler)
		protected.DELETE("/users/me", deleteAccountHandler)
		protected.GET("/users/:id/presence", presenceHandler)
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8081"
	}
	logger.Info("User Service starting", zap.String("port", port))
	r.Run(":" + port)
}
