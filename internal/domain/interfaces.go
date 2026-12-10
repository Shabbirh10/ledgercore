package domain

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// AccountRepository manages persistent account state and row locking.
type AccountRepository interface {
	Create(ctx context.Context, tx pgx.Tx, userID string, currency Currency, accountType AccountType) (Account, error)
	GetByID(ctx context.Context, id uuid.UUID) (Account, error)
	List(ctx context.Context, limit int) ([]Account, error)
	GetSystemAccount(ctx context.Context, tx pgx.Tx, currency Currency, accountType AccountType) (Account, error)
	LockAccountsOrdered(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) (map[uuid.UUID]Account, error)
	UpdateBalance(ctx context.Context, tx pgx.Tx, id uuid.UUID, delta int64) (Account, error)
}

// LedgerRepository manages transactions and immutable double-entry records.
type LedgerRepository interface {
	CreateTransaction(ctx context.Context, tx pgx.Tx, idempotencyKey string, txType TransactionType, status TransactionStatus, metadata map[string]any) (Transaction, error)
	CreateLedgerEntries(ctx context.Context, tx pgx.Tx, entries []LedgerEntry) error
	GetAuditTrail(ctx context.Context, accountID uuid.UUID, limit int) ([]AuditTrailEntry, error)
	GetCurrencyConservation(ctx context.Context) (map[Currency]int64, error)
}

// WebhookRepository manages merchant webhook endpoints and delivery logs.
type WebhookRepository interface {
	CreateWebhook(ctx context.Context, merchantID, targetURL, secret string) (Webhook, error)
	ListActiveWebhooks(ctx context.Context) ([]Webhook, error)
	ListRecentDeliveries(ctx context.Context, limit int) ([]WebhookDelivery, error)
	RecordDelivery(ctx context.Context, delivery WebhookDelivery) error
}

// FXRateProvider calculates deterministic decimal exchange rates without float math.
type FXRateProvider interface {
	Quote(from, to Currency, sourceAmount int64) (FXQuote, error)
	Rates() map[Currency]string
}

// EventPublisher emits completed transaction events and DLQ messages.
type EventPublisher interface {
	PublishCompleted(ctx context.Context, event TransactionCompletedEvent) error
	PublishDLQ(ctx context.Context, key string, payload []byte) error
}

// CachedHTTPResponse represents a serialized HTTP response cached for idempotency.
type CachedHTTPResponse struct {
	RequestHash string `json:"request_hash"`
	StatusCode  int    `json:"status_code"`
	ContentType string `json:"content_type"`
	Body        string `json:"body"`
	InFlight    bool   `json:"in_flight"`
}

// IdempotencyStore manages idempotency keys in Redis.
type IdempotencyStore interface {
	Acquire(ctx context.Context, key, requestHash string, lockTTL time.Duration) (*CachedHTTPResponse, error)
	SaveResponse(ctx context.Context, key string, resp CachedHTTPResponse, ttl time.Duration) error
	Release(ctx context.Context, key string) error
}

// RateLimiter enforces request quotas in Redis.
type RateLimiter interface {
	Allow(ctx context.Context, identifier string) (allowed bool, remaining int, retryAfter time.Duration, err error)
}
