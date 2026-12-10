package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"

	"github.com/shabbir/multi-currency-ledger/internal/config"
	"github.com/shabbir/multi-currency-ledger/internal/domain"
	"github.com/shabbir/multi-currency-ledger/internal/handler"
	"github.com/shabbir/multi-currency-ledger/internal/repository"
	"github.com/shabbir/multi-currency-ledger/internal/service"
)

type testEnv struct {
	cfg         config.Config
	pool        *pgxpool.Pool
	redisClient *redis.Client
	eventBus    *service.KafkaEventBus
	ledger      *service.LedgerService
	webhookRepo *repository.PostgresWebhookRepository
	router      *gin.Engine
}

func setupTestEnv(t *testing.T, rateLimit int) *testEnv {
	t.Helper()
	gin.SetMode(gin.TestMode)

	cfg := config.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := repository.NewPool(ctx, cfg.DatabaseURL)
	require.NoError(t, err, "postgres must be running and migrated via docker compose")
	t.Cleanup(pool.Close)

	redisClient := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	require.NoError(t, redisClient.Ping(ctx).Err(), "redis must be running")
	t.Cleanup(func() { _ = redisClient.Close() })

	err = service.EnsureTopics(ctx, cfg.KafkaBrokers, cfg.KafkaTopicCompleted, cfg.KafkaTopicDLQ)
	require.NoError(t, err, "redpanda/kafka must be running")

	eventBus := service.NewKafkaEventBus(cfg.KafkaBrokers, cfg.KafkaTopicCompleted, cfg.KafkaTopicDLQ)
	t.Cleanup(func() { _ = eventBus.Close() })

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	accountRepo := repository.NewAccountRepository(pool)
	ledgerRepo := repository.NewLedgerRepository(pool)
	webhookRepo := repository.NewWebhookRepository(pool)

	fxService := service.NewSimulatedFXService()
	ledgerService := service.NewLedgerService(pool, accountRepo, ledgerRepo, fxService, eventBus, logger)
	idempService := service.NewRedisIdempotencyService(redisClient)
	limiter := service.NewRedisRateLimiter(redisClient, rateLimit, time.Minute)

	router := handler.NewRouter(handler.RouterDependencies{
		AccountHandler:  handler.NewAccountHandler(ledgerService),
		TransferHandler: handler.NewTransferHandler(ledgerService),
		WebhookHandler:  handler.NewWebhookHandler(webhookRepo),
		HealthHandler:   handler.NewHealthHandler(pool, redisClient, cfg.KafkaBrokers),
		Idempotency:     idempService,
		RateLimiter:     limiter,
		IdempotencyTTL:  24 * time.Hour,
	})

	return &testEnv{
		cfg:         cfg,
		pool:        pool,
		redisClient: redisClient,
		eventBus:    eventBus,
		ledger:      ledgerService,
		webhookRepo: webhookRepo,
		router:      router,
	}
}

func doJSONRequest(t *testing.T, r http.Handler, method, path string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		require.NoError(t, err)
		reader = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, reader)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

func assertLedgerConservation(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rows, err := pool.Query(ctx, `
		SELECT a.currency, COALESCE(SUM(le.amount), 0) AS net_entries
		FROM accounts a
		LEFT JOIN ledger_entries le ON le.account_id = a.id
		GROUP BY a.currency`)
	require.NoError(t, err)
	defer rows.Close()

	for rows.Next() {
		var currency string
		var net int64
		require.NoError(t, rows.Scan(&currency, &net))
		require.Equal(t, int64(0), net, "double-entry sum must be strictly zero for currency %s", currency)
	}
	require.NoError(t, rows.Err())
}

func TestHealthEndpoint(t *testing.T) {
	env := setupTestEnv(t, 1000)

	rec := doJSONRequest(t, env.router, http.MethodGet, "/health", nil, nil)
	require.Equal(t, http.StatusOK, rec.Code)

	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, "healthy", body["status"])
}

func TestAccountCreationAndAuditTrail(t *testing.T) {
	env := setupTestEnv(t, 1000)

	rec := doJSONRequest(t, env.router, http.MethodPost, "/v1/accounts", map[string]any{
		"user_id":         "user-audit-" + uuid.NewString(),
		"currency":        "AED",
		"initial_balance": 25050,
	}, map[string]string{"X-Client-ID": "test-audit"})
	require.Equal(t, http.StatusCreated, rec.Code)

	var acc domain.Account
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &acc))
	require.Equal(t, int64(25050), acc.Balance)
	require.Equal(t, "250.50", acc.BalanceFormatted)

	balRec := doJSONRequest(t, env.router, http.MethodGet, "/v1/accounts/"+acc.ID.String()+"/balance", nil, map[string]string{"X-Client-ID": "test-audit"})
	require.Equal(t, http.StatusOK, balRec.Code)

	var balResp domain.AccountBalanceResponse
	require.NoError(t, json.Unmarshal(balRec.Body.Bytes(), &balResp))
	require.Equal(t, int64(25050), balResp.Account.Balance)
	require.Len(t, balResp.AuditTrail, 1)
	require.Equal(t, domain.TxTypeDeposit, balResp.AuditTrail[0].TransactionType)
	require.Equal(t, int64(25050), balResp.AuditTrail[0].Amount)

	assertLedgerConservation(t, env.pool)
}

func TestTransferAndRedisIdempotency(t *testing.T) {
	env := setupTestEnv(t, 1000)
	clientID := "idemp-client-" + uuid.NewString()

	accA := createTestAccount(t, env, "alice-"+uuid.NewString(), "USD", 50000, clientID)
	accB := createTestAccount(t, env, "bob-"+uuid.NewString(), "USD", 10000, clientID)

	// 1. Missing Idempotency-Key -> 400
	missingRec := doJSONRequest(t, env.router, http.MethodPost, "/v1/transfers", map[string]any{
		"source_account_id":      accA.ID,
		"destination_account_id": accB.ID,
		"amount":                 5000,
	}, map[string]string{"X-Client-ID": clientID})
	require.Equal(t, http.StatusBadRequest, missingRec.Code)

	// 2. First transfer -> 201
	idempKey := "idem-" + uuid.NewString()
	payload := map[string]any{
		"source_account_id":      accA.ID,
		"destination_account_id": accB.ID,
		"amount":                 12500,
	}
	firstRec := doJSONRequest(t, env.router, http.MethodPost, "/v1/transfers", payload, map[string]string{
		"X-Client-ID":     clientID,
		"Idempotency-Key": idempKey,
	})
	require.Equal(t, http.StatusCreated, firstRec.Code)
	require.Empty(t, firstRec.Header().Get("X-Idempotent-Replayed"))

	// 3. Replay identical payload -> exact cached response with X-Idempotent-Replayed: true
	replayRec := doJSONRequest(t, env.router, http.MethodPost, "/v1/transfers", payload, map[string]string{
		"X-Client-ID":     clientID,
		"Idempotency-Key": idempKey,
	})
	require.Equal(t, http.StatusCreated, replayRec.Code)
	require.Equal(t, "true", replayRec.Header().Get("X-Idempotent-Replayed"))
	require.JSONEq(t, firstRec.Body.String(), replayRec.Body.String())

	// 4. Reuse same Idempotency-Key with different payload -> 409 Conflict
	conflictPayload := map[string]any{
		"source_account_id":      accA.ID,
		"destination_account_id": accB.ID,
		"amount":                 9999,
	}
	conflictRec := doJSONRequest(t, env.router, http.MethodPost, "/v1/transfers", conflictPayload, map[string]string{
		"X-Client-ID":     clientID,
		"Idempotency-Key": idempKey,
	})
	require.Equal(t, http.StatusConflict, conflictRec.Code)

	// Verify balances only moved once (50000 - 12500 = 37500, 10000 + 12500 = 22500)
	balA := getTestBalance(t, env, accA.ID, clientID)
	balB := getTestBalance(t, env, accB.ID, clientID)
	require.Equal(t, int64(37500), balA.Account.Balance)
	require.Equal(t, int64(22500), balB.Account.Balance)

	// 5. Insufficient funds -> 422
	insuffRec := doJSONRequest(t, env.router, http.MethodPost, "/v1/transfers", map[string]any{
		"source_account_id":      accA.ID,
		"destination_account_id": accB.ID,
		"amount":                 9999999,
	}, map[string]string{
		"X-Client-ID":     clientID,
		"Idempotency-Key": "idem-" + uuid.NewString(),
	})
	require.Equal(t, http.StatusUnprocessableEntity, insuffRec.Code)

	assertLedgerConservation(t, env.pool)
}

func TestFXConvertAtomicSwap(t *testing.T) {
	env := setupTestEnv(t, 1000)
	clientID := "fx-client-" + uuid.NewString()

	aedAcc := createTestAccount(t, env, "uae-user-"+uuid.NewString(), "AED", 10000, clientID) // 100.00 AED
	usdAcc := createTestAccount(t, env, "us-user-"+uuid.NewString(), "USD", 0, clientID)

	rec := doJSONRequest(t, env.router, http.MethodPost, "/v1/fx-convert", map[string]any{
		"source_account_id":      aedAcc.ID,
		"destination_account_id": usdAcc.ID,
		"amount":                 10000,
	}, map[string]string{
		"X-Client-ID":     clientID,
		"Idempotency-Key": "fx-" + uuid.NewString(),
	})
	require.Equal(t, http.StatusCreated, rec.Code)

	var resp domain.TransferResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Equal(t, domain.TxTypeFXSwap, resp.Transaction.Type)
	require.Equal(t, int64(10000), resp.SourceAmount)
	require.Equal(t, int64(2723), resp.TargetAmount)

	require.Equal(t, int64(0), getTestBalance(t, env, aedAcc.ID, clientID).Account.Balance)
	require.Equal(t, int64(2723), getTestBalance(t, env, usdAcc.ID, clientID).Account.Balance)

	assertLedgerConservation(t, env.pool)
}

// TestConcurrentBidirectionalTransfers50Goroutines spawns 50 goroutines executing
// simultaneous bidirectional transfers (25 A->B, 25 B->A) to prove deadlock-freedom,
// zero lost updates, and exact mathematical balance conservation.
func TestConcurrentBidirectionalTransfers50Goroutines(t *testing.T) {
	env := setupTestEnv(t, 5000)
	clientID := "stress-client-" + uuid.NewString()

	const initialBalance int64 = 1_000_000
	const transferAmount int64 = 1_000
	const goroutines = 50

	accA := createTestAccount(t, env, "stress-a-"+uuid.NewString(), "USD", initialBalance, clientID)
	accB := createTestAccount(t, env, "stress-b-"+uuid.NewString(), "USD", initialBalance, clientID)

	startBarrier := make(chan struct{})
	var wg sync.WaitGroup
	var errCount atomic.Int64
	errMsgs := make(chan string, goroutines)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startBarrier

			srcID, dstID := accA.ID, accB.ID
			if idx%2 == 1 {
				srcID, dstID = accB.ID, accA.ID
			}

			rec := doJSONRequest(t, env.router, http.MethodPost, "/v1/transfers", map[string]any{
				"source_account_id":      srcID,
				"destination_account_id": dstID,
				"amount":                 transferAmount,
			}, map[string]string{
				"X-Client-ID":     fmt.Sprintf("%s-%d", clientID, idx),
				"Idempotency-Key": fmt.Sprintf("stress-%s-%d", uuid.NewString(), idx),
			})
			if rec.Code != http.StatusCreated {
				errCount.Add(1)
				errMsgs <- fmt.Sprintf("goroutine %d status=%d body=%s", idx, rec.Code, rec.Body.String())
			}
		}(i)
	}

	close(startBarrier)
	wg.Wait()
	close(errMsgs)

	for msg := range errMsgs {
		t.Logf("unexpected error: %s", msg)
	}
	require.Equal(t, int64(0), errCount.Load(), "all 50 concurrent bidirectional transfers must succeed with zero deadlocks")

	finalA := getTestBalance(t, env, accA.ID, clientID)
	finalB := getTestBalance(t, env, accB.ID, clientID)

	require.Equal(t, initialBalance*2, finalA.Account.Balance+finalB.Account.Balance, "total balance must be strictly conserved")
	require.Equal(t, initialBalance, finalA.Account.Balance, "25 outgoing and 25 incoming equal transfers must leave A balanced")
	require.Equal(t, initialBalance, finalB.Account.Balance, "25 outgoing and 25 incoming equal transfers must leave B balanced")
	require.Equal(t, accA.Version+goroutines, finalA.Account.Version, "optimistic version on A must reflect all 50 mutations")
	require.Equal(t, accB.Version+goroutines, finalB.Account.Version, "optimistic version on B must reflect all 50 mutations")

	assertLedgerConservation(t, env.pool)
}

func TestRateLimiterEnforcement(t *testing.T) {
	env := setupTestEnv(t, 5)
	clientID := "ratelimit-client-" + uuid.NewString()

	for i := 0; i < 5; i++ {
		rec := doJSONRequest(t, env.router, http.MethodPost, "/v1/accounts", map[string]any{
			"user_id":  "rl-user-" + uuid.NewString(),
			"currency": "EUR",
		}, map[string]string{"X-Client-ID": clientID})
		require.Equal(t, http.StatusCreated, rec.Code)
	}

	blocked := doJSONRequest(t, env.router, http.MethodPost, "/v1/accounts", map[string]any{
		"user_id":  "rl-user-blocked",
		"currency": "EUR",
	}, map[string]string{"X-Client-ID": clientID})
	require.Equal(t, http.StatusTooManyRequests, blocked.Code)
	require.NotEmpty(t, blocked.Header().Get("Retry-After"))
}

func TestWebhookHMACDeliveryAndDLQ(t *testing.T) {
	env := setupTestEnv(t, 1000)

	var deliveredBody []byte
	var deliveredSig string
	var deliveredMu sync.Mutex
	deliveredCh := make(chan struct{}, 1)

	goodServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		deliveredMu.Lock()
		deliveredBody = body
		deliveredSig = r.Header.Get("X-Ledger-Signature")
		deliveredMu.Unlock()
		select {
		case deliveredCh <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer goodServer.Close()

	var failCalls atomic.Int32
	badServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		failCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer badServer.Close()

	secret := "whsec_test_" + uuid.NewString()
	goodWH, err := env.webhookRepo.CreateWebhook(context.Background(), "merchant-good-"+uuid.NewString(), goodServer.URL, secret)
	require.NoError(t, err)
	badWH, err := env.webhookRepo.CreateWebhook(context.Background(), "merchant-bad-"+uuid.NewString(), badServer.URL, "whsec_bad")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = env.pool.Exec(context.Background(), `UPDATE webhooks SET active = FALSE WHERE id = ANY($1)`, []uuid.UUID{goodWH.ID, badWH.ID})
	})

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// Use dedicated topic & group for deterministic isolated verification of the worker + DLQ pipeline.
	testTopic := "test.tx.completed." + uuid.NewString()
	testDLQ := "test.tx.dlq." + uuid.NewString()
	require.NoError(t, service.EnsureTopics(context.Background(), env.cfg.KafkaBrokers, testTopic, testDLQ))

	bus := service.NewKafkaEventBus(env.cfg.KafkaBrokers, testTopic, testDLQ)
	defer bus.Close()

	// Create real accounts and a real committed transfer so foreign keys in webhook_deliveries are satisfied end-to-end.
	accRepo := repository.NewAccountRepository(env.pool)
	ledgerRepo := repository.NewLedgerRepository(env.pool)
	isolatedLedger := service.NewLedgerService(env.pool, accRepo, ledgerRepo, service.NewSimulatedFXService(), bus, logger)

	accA, err := env.ledger.CreateAccount(context.Background(), domain.CreateAccountRequest{
		UserID:         "wh-src-" + uuid.NewString(),
		Currency:       domain.CurrencyUSD,
		InitialBalance: 5000,
	})
	require.NoError(t, err)
	accB, err := env.ledger.CreateAccount(context.Background(), domain.CreateAccountRequest{
		UserID:   "wh-dst-" + uuid.NewString(),
		Currency: domain.CurrencyUSD,
	})
	require.NoError(t, err)

	worker := service.NewWebhookWorker(
		env.cfg.KafkaBrokers,
		testTopic,
		"test-group-"+uuid.NewString(),
		env.webhookRepo,
		bus,
		3,
		20*time.Millisecond,
		logger,
	)

	workerCtx, cancelWorker := context.WithCancel(context.Background())
	defer cancelWorker()
	go func() { _ = worker.Run(workerCtx) }()

	txResp, err := isolatedLedger.Transfer(context.Background(), "wh-tx-"+uuid.NewString(), domain.TransferRequest{
		SourceAccountID:      accA.ID,
		DestinationAccountID: accB.ID,
		Amount:               1500,
	})
	require.NoError(t, err)
	txID := txResp.Transaction.ID

	select {
	case <-deliveredCh:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for signed webhook delivery")
	}

	deliveredMu.Lock()
	expectedSig := service.SignPayload(secret, deliveredBody)
	require.Equal(t, expectedSig, deliveredSig, "webhook signature must match HMAC-SHA256")
	deliveredMu.Unlock()

	// Wait briefly for the 3 retry attempts on the failing webhook to complete and hit DLQ.
	require.Eventually(t, func() bool {
		return failCalls.Load() == 3
	}, 10*time.Second, 25*time.Millisecond, "failing webhook must be retried 3 times")

	var dlqCount int
	require.Eventually(t, func() bool {
		err := env.pool.QueryRow(context.Background(),
			`SELECT COUNT(*) FROM webhook_deliveries WHERE webhook_id = $1 AND transaction_id = $2 AND status = 'DLQ' AND attempts = 3`,
			badWH.ID, txID,
		).Scan(&dlqCount)
		return err == nil && dlqCount == 1
	}, 10*time.Second, 50*time.Millisecond, "failed webhook must be recorded in DLQ table")

	// Verify DLQ topic also received the dead-lettered message.
	dlqReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   env.cfg.KafkaBrokers,
		Topic:     testDLQ,
		Partition: 0,
		MinBytes:  1,
		MaxBytes:  1e6,
	})
	defer dlqReader.Close()

	readCtx, cancelRead := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelRead()
	dlqMsg, err := dlqReader.ReadMessage(readCtx)
	require.NoError(t, err)
	require.Contains(t, string(dlqMsg.Value), txID.String())
}

func createTestAccount(t *testing.T, env *testEnv, userID, currency string, initialBalance int64, clientID string) domain.Account {
	t.Helper()
	rec := doJSONRequest(t, env.router, http.MethodPost, "/v1/accounts", map[string]any{
		"user_id":         userID,
		"currency":        currency,
		"initial_balance": initialBalance,
	}, map[string]string{"X-Client-ID": clientID})
	require.Equal(t, http.StatusCreated, rec.Code)

	var acc domain.Account
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &acc))
	return acc
}

func getTestBalance(t *testing.T, env *testEnv, id uuid.UUID, clientID string) domain.AccountBalanceResponse {
	t.Helper()
	rec := doJSONRequest(t, env.router, http.MethodGet, "/v1/accounts/"+id.String()+"/balance", nil, map[string]string{
		"X-Client-ID": clientID,
	})
	require.Equal(t, http.StatusOK, rec.Code)

	var resp domain.AccountBalanceResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	return resp
}
