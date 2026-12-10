package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds application runtime configuration loaded from environment variables.
type Config struct {
	Port                string
	DatabaseURL         string
	RedisAddr           string
	RedisPassword       string
	RedisDB             int
	KafkaBrokers        []string
	KafkaTopicCompleted string
	KafkaTopicDLQ       string
	KafkaConsumerGroup  string
	RateLimitRequests   int
	RateLimitWindow     time.Duration
	IdempotencyTTL      time.Duration
	WebhookMaxAttempts  int
	WebhookBackoffBase  time.Duration
}

// Load reads environment variables and applies sensible local-dev defaults.
func Load() Config {
	return Config{
		Port:                getEnv("PORT", "8080"),
		DatabaseURL:         getEnv("DATABASE_URL", "postgres://ledger:ledger_secret@localhost:5432/ledger_db?sslmode=disable"),
		RedisAddr:           getEnv("REDIS_ADDR", "localhost:6380"),
		RedisPassword:       getEnv("REDIS_PASSWORD", ""),
		RedisDB:             getEnvInt("REDIS_DB", 0),
		KafkaBrokers:        splitAndTrim(getEnv("KAFKA_BROKERS", "localhost:9092")),
		KafkaTopicCompleted: getEnv("KAFKA_TOPIC_COMPLETED", "transaction.completed"),
		KafkaTopicDLQ:       getEnv("KAFKA_TOPIC_DLQ", "transaction.completed.dlq"),
		KafkaConsumerGroup:  getEnv("KAFKA_CONSUMER_GROUP", "ledger-webhook-worker"),
		RateLimitRequests:   getEnvInt("RATE_LIMIT_REQUESTS", 120),
		RateLimitWindow:     time.Duration(getEnvInt("RATE_LIMIT_WINDOW_SEC", 60)) * time.Second,
		IdempotencyTTL:      24 * time.Hour,
		WebhookMaxAttempts:  getEnvInt("WEBHOOK_MAX_ATTEMPTS", 3),
		WebhookBackoffBase:  time.Duration(getEnvInt("WEBHOOK_BACKOFF_MS", 500)) * time.Millisecond,
	}
}

func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(v)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}

func splitAndTrim(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return []string{"localhost:9092"}
	}
	return out
}
