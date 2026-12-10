package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

type HealthHandler struct {
	pool         *pgxpool.Pool
	redisClient  *redis.Client
	kafkaBrokers []string
}

func NewHealthHandler(pool *pgxpool.Pool, redisClient *redis.Client, kafkaBrokers []string) *HealthHandler {
	return &HealthHandler{
		pool:         pool,
		redisClient:  redisClient,
		kafkaBrokers: kafkaBrokers,
	}
}

func (h *HealthHandler) Check(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()

	status := http.StatusOK
	deps := gin.H{
		"postgres": "up",
		"redis":    "up",
		"kafka":    "up",
	}

	if err := h.pool.Ping(ctx); err != nil {
		deps["postgres"] = "down: " + err.Error()
		status = http.StatusServiceUnavailable
	}

	if err := h.redisClient.Ping(ctx).Err(); err != nil {
		deps["redis"] = "down: " + err.Error()
		status = http.StatusServiceUnavailable
	}

	if err := checkKafka(ctx, h.kafkaBrokers); err != nil {
		deps["kafka"] = "down: " + err.Error()
		status = http.StatusServiceUnavailable
	}

	overall := "healthy"
	if status != http.StatusOK {
		overall = "degraded"
	}

	c.JSON(status, gin.H{
		"status":       overall,
		"dependencies": deps,
	})
}

func checkKafka(ctx context.Context, brokers []string) error {
	dialer := &kafka.Dialer{Timeout: 2 * time.Second}
	var lastErr error
	for _, b := range brokers {
		conn, err := dialer.DialContext(ctx, "tcp", b)
		if err != nil {
			lastErr = err
			continue
		}
		_, brokerErr := conn.Brokers()
		_ = conn.Close()
		if brokerErr == nil {
			return nil
		}
		lastErr = brokerErr
	}
	return lastErr
}
