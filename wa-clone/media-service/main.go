package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/joho/godotenv"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

// =====================
// MOCK E2E ENCRYPTION
// =====================

var encryptionKey []byte // set from env in setupSecrets(), must be exactly 32 bytes (AES-256)

func encrypt(data []byte) (string, error) {
	block, err := aes.NewCipher(encryptionKey)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err = io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	encrypted := gcm.Seal(nonce, nonce, data, nil)
	return base64.StdEncoding.EncodeToString(encrypted), nil
}

func decrypt(encoded string) ([]byte, error) {
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(encryptionKey)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonceSize := gcm.NonceSize()
	nonce, ciphertext := data[:nonceSize], data[nonceSize:]
	return gcm.Open(nil, nonce, ciphertext, nil)
}

// =====================
// JWT
// =====================

var (
	jwtSecret []byte
	logger    *zap.Logger
)

func setupSecrets() {
	secret := os.Getenv("JWT_SECRET")
	if secret == "" {
		secret = "wa-clone-secret"
		logger.Warn("JWT_SECRET not set, using insecure dev default - do not use in production")
	}
	jwtSecret = []byte(secret)

	key := os.Getenv("ENCRYPTION_KEY")
	if key == "" {
		key = "wa-clone-32byte-encryption-key!!"
		logger.Warn("ENCRYPTION_KEY not set, using insecure dev default - do not use in production")
	}
	if len(key) != 32 {
		logger.Fatal("ENCRYPTION_KEY must be exactly 32 bytes for AES-256", zap.Int("got_length", len(key)))
	}
	encryptionKey = []byte(key)
}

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
			Name: "media_service_http_requests_total",
			Help: "Total number of HTTP requests processed, labeled by method, path, and status.",
		},
		[]string{"method", "path", "status"},
	)
	httpRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "media_service_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method", "path"},
	)
	uploadsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "media_service_uploads_total",
			Help: "Total number of media uploads, labeled by file extension.",
		},
		[]string{"ext"},
	)
	uploadBytesTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "media_service_upload_bytes_total",
			Help: "Total bytes uploaded across all files.",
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

func authMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		authHeader := c.GetHeader("Authorization")
		if authHeader == "" || !strings.HasPrefix(authHeader, "Bearer ") {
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

// POST /media/upload → upload foto/dokumen dengan mock E2E encryption
func uploadHandler(c *gin.Context) {
	userID, _ := c.Get("userID")

	file, header, err := c.Request.FormFile("file")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "No file uploaded"})
		return
	}
	defer file.Close()

	// validasi tipe file
	ext := strings.ToLower(filepath.Ext(header.Filename))
	allowed := map[string]bool{".jpg": true, ".jpeg": true, ".png": true, ".pdf": true, ".doc": true, ".docx": true, ".mp4": true}
	if !allowed[ext] {
		logger.Warn("upload rejected - disallowed file type", zap.String("user_id", userID.(string)), zap.String("ext", ext))
		c.JSON(http.StatusBadRequest, gin.H{"error": "File type not allowed"})
		return
	}

	// baca file
	fileData, err := io.ReadAll(file)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to read file"})
		return
	}

	// mock E2E encryption
	encrypted, err := encrypt(fileData)
	if err != nil {
		logger.Error("encryption failed", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Encryption failed"})
		return
	}

	// simpan ke local storage (di production pakai S3)
	uploadDir := "./uploads"
	os.MkdirAll(uploadDir, 0755)
	filename := fmt.Sprintf("%s_%s%s", uuid.New().String(), userID.(string)[:8], ext)
	filePath := filepath.Join(uploadDir, filename)

	// simpan versi encrypted
	if err := os.WriteFile(filePath+".enc", []byte(encrypted), 0644); err != nil {
		logger.Error("failed to save file", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to save file"})
		return
	}

	mediaURL := fmt.Sprintf("%s/media/%s", os.Getenv("BASE_URL"), filename)

	uploadsTotal.WithLabelValues(ext).Inc()
	uploadBytesTotal.Add(float64(header.Size))

	logger.Info("file uploaded",
		zap.String("user_id", userID.(string)),
		zap.String("filename", filename),
		zap.Int64("size_bytes", header.Size),
	)

	c.JSON(http.StatusOK, gin.H{
		"media_url":   mediaURL,
		"filename":    filename,
		"size":        header.Size,
		"encrypted":   true,
		"uploaded_at": time.Now(),
	})
}

// GET /media/:filename → serve file (decrypt dulu)
func serveFileHandler(c *gin.Context) {
	filename := c.Param("filename")
	filePath := filepath.Join("./uploads", filename+".enc")

	encrypted, err := os.ReadFile(filePath)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "File not found"})
		return
	}

	// decrypt
	decrypted, err := decrypt(string(encrypted))
	if err != nil {
		logger.Error("decryption failed", zap.String("filename", filename), zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Decryption failed"})
		return
	}

	ext := strings.ToLower(filepath.Ext(filename))
	contentType := "application/octet-stream"
	switch ext {
	case ".jpg", ".jpeg":
		contentType = "image/jpeg"
	case ".png":
		contentType = "image/png"
	case ".pdf":
		contentType = "application/pdf"
	case ".mp4":
		contentType = "video/mp4"
	}

	c.Data(http.StatusOK, contentType, decrypted)
}

// DELETE /media/:filename → GDPR delete
func deleteFileHandler(c *gin.Context) {
	filename := c.Param("filename")
	filePath := filepath.Join("./uploads", filename+".enc")
	if err := os.Remove(filePath); err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "File not found"})
		return
	}
	logger.Info("file deleted (GDPR)", zap.String("filename", filename))
	c.JSON(http.StatusOK, gin.H{"message": "File deleted"})
}

// GET /healthz → basic liveness probe (useful for monitoring stack)
func healthzHandler(c *gin.Context) {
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

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(loggingMiddleware())
	r.Use(metricsMiddleware())

	// monitoring & health endpoints
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))
	r.GET("/healthz", healthzHandler)

	// serve file ga perlu auth (pakai signed URL di production)
	r.GET("/media/:filename", serveFileHandler)

	protected := r.Group("/")
	protected.Use(authMiddleware())
	{
		protected.POST("/media/upload", uploadHandler)
		protected.DELETE("/media/:filename", deleteFileHandler)
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8083"
	}
	logger.Info("Media Service starting", zap.String("port", port))
	r.Run(":" + port)
}
