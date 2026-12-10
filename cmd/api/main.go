package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/shabbir/multi-currency-ledger/internal/config"
	"github.com/shabbir/multi-currency-ledger/internal/handler"
	"github.com/shabbir/multi-currency-ledger/internal/repository"
	"github.com/shabbir/multi-currency-ledger/internal/service"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.Load()

	rootCtx, cancelRoot := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancelRoot()

	// 1. PostgreSQL Connection Pool
	pool, err := repository.NewPool(rootCtx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("failed to initialize postgres pool", slog.Any("error", err))
		os.Exit(1)
	}
	defer pool.Close()

	// 2. Redis Client
	redisClient := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	if err := redisClient.Ping(rootCtx).Err(); err != nil {
		logger.Error("failed to connect to redis", slog.Any("error", err))
		os.Exit(1)
	}
	defer redisClient.Close()

	// 3. Kafka / Redpanda Topics & Producer
	if err := service.EnsureTopics(rootCtx, cfg.KafkaBrokers, cfg.KafkaTopicCompleted, cfg.KafkaTopicDLQ); err != nil {
		logger.Warn("kafka topic initialization warning", slog.Any("error", err))
	}
	eventBus := service.NewKafkaEventBus(cfg.KafkaBrokers, cfg.KafkaTopicCompleted, cfg.KafkaTopicDLQ)
	defer eventBus.Close()

	// 4. Repositories & Services
	accountRepo := repository.NewAccountRepository(pool)
	ledgerRepo := repository.NewLedgerRepository(pool)
	webhookRepo := repository.NewWebhookRepository(pool)

	fxService := service.NewSimulatedFXService()
	ledgerService := service.NewLedgerService(pool, accountRepo, ledgerRepo, fxService, eventBus, logger)
	idempotencyService := service.NewRedisIdempotencyService(redisClient)
	rateLimiter := service.NewRedisRateLimiter(redisClient, cfg.RateLimitRequests, cfg.RateLimitWindow)

	// 5. Background Kafka Webhook Worker
	worker := service.NewWebhookWorker(
		cfg.KafkaBrokers,
		cfg.KafkaTopicCompleted,
		cfg.KafkaConsumerGroup,
		webhookRepo,
		eventBus,
		cfg.WebhookMaxAttempts,
		cfg.WebhookBackoffBase,
		logger,
	)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := worker.Run(rootCtx); err != nil {
			logger.Error("webhook worker exited with error", slog.Any("error", err))
		}
	}()

	// 6. HTTP Router & Server
	router := handler.NewRouter(handler.RouterDependencies{
		AccountHandler:  handler.NewAccountHandler(ledgerService),
		TransferHandler: handler.NewTransferHandler(ledgerService),
		WebhookHandler:  handler.NewWebhookHandler(webhookRepo),
		HealthHandler:   handler.NewHealthHandler(pool, redisClient, cfg.KafkaBrokers),
		Idempotency:     idempotencyService,
		RateLimiter:     rateLimiter,
		IdempotencyTTL:  cfg.IdempotencyTTL,
	})

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("ledger API server listening", slog.String("port", cfg.Port))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", slog.Any("error", err))
			cancelRoot()
		}
	}()

	<-rootCtx.Done()
	logger.Info("shutting down gracefully")

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown error", slog.Any("error", err))
	}

	wg.Wait()
	logger.Info("shutdown complete")
}
