package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

// Currency represents supported ISO-4217 currency codes.
type Currency string

const (
	CurrencyAED Currency = "AED"
	CurrencyUSD Currency = "USD"
	CurrencyEUR Currency = "EUR"
	CurrencyINR Currency = "INR"
)

// IsValid checks whether the currency is supported by the ledger.
func (c Currency) IsValid() bool {
	switch c {
	case CurrencyAED, CurrencyUSD, CurrencyEUR, CurrencyINR:
		return true
	default:
		return false
	}
}

// FormatMinorUnits converts int64 minor units (e.g. fils/cents) into a fixed 2-decimal string without float math.
func FormatMinorUnits(amount int64) string {
	return decimal.New(amount, -2).StringFixed(2)
}

// AccountType differentiates customer wallets from internal system accounts.
type AccountType string

const (
	AccountTypeUSER     AccountType = "USER"
	AccountTypeTREASURY AccountType = "TREASURY"
	AccountTypeCLEARING AccountType = "CLEARING"
)

// Account represents a single-currency ledger wallet.
type Account struct {
	ID               uuid.UUID   `json:"id"`
	UserID           string      `json:"user_id"`
	Currency         Currency    `json:"currency"`
	AccountType      AccountType `json:"account_type"`
	Balance          int64       `json:"balance"`
	BalanceFormatted string      `json:"balance_formatted"`
	Version          int64       `json:"version"`
	CreatedAt        time.Time   `json:"created_at"`
	UpdatedAt        time.Time   `json:"updated_at"`
}

// TransactionType classifies ledger movements.
type TransactionType string

const (
	TxTypeTransfer TransactionType = "TRANSFER"
	TxTypeDeposit  TransactionType = "DEPOSIT"
	TxTypeFXSwap   TransactionType = "FX_SWAP"
)

// TransactionStatus tracks transaction lifecycle state.
type TransactionStatus string

const (
	TxStatusPending   TransactionStatus = "PENDING"
	TxStatusCompleted TransactionStatus = "COMPLETED"
	TxStatusFailed    TransactionStatus = "FAILED"
)

// Transaction represents an atomic financial event in the ledger.
type Transaction struct {
	ID             uuid.UUID         `json:"id"`
	IdempotencyKey string            `json:"idempotency_key"`
	Type           TransactionType   `json:"type"`
	Status         TransactionStatus `json:"status"`
	Metadata       map[string]any    `json:"metadata"`
	CreatedAt      time.Time         `json:"created_at"`
}

// LedgerEntry is an immutable signed double-entry line item.
type LedgerEntry struct {
	ID            uuid.UUID `json:"id"`
	TransactionID uuid.UUID `json:"transaction_id"`
	AccountID     uuid.UUID `json:"account_id"`
	Amount        int64     `json:"amount"`
	CreatedAt     time.Time `json:"created_at"`
}

// AuditTrailEntry combines a ledger entry with parent transaction details.
type AuditTrailEntry struct {
	EntryID         uuid.UUID         `json:"entry_id"`
	TransactionID   uuid.UUID         `json:"transaction_id"`
	TransactionType TransactionType   `json:"transaction_type"`
	Status          TransactionStatus `json:"status"`
	Amount          int64             `json:"amount"`
	AmountFormatted string            `json:"amount_formatted"`
	IdempotencyKey  string            `json:"idempotency_key"`
	Metadata        map[string]any    `json:"metadata"`
	CreatedAt       time.Time         `json:"created_at"`
}

// AccountBalanceResponse is returned by GET /v1/accounts/:id/balance.
type AccountBalanceResponse struct {
	Account    Account           `json:"account"`
	AuditTrail []AuditTrailEntry `json:"audit_trail"`
}

// CreateAccountRequest defines the payload for POST /v1/accounts.
type CreateAccountRequest struct {
	UserID         string         `json:"user_id" binding:"required"`
	Currency       Currency       `json:"currency" binding:"required"`
	InitialBalance int64          `json:"initial_balance"`
	Metadata       map[string]any `json:"metadata,omitempty"`
}

// TransferRequest defines the payload for POST /v1/transfers.
type TransferRequest struct {
	SourceAccountID      uuid.UUID      `json:"source_account_id" binding:"required"`
	DestinationAccountID uuid.UUID      `json:"destination_account_id" binding:"required"`
	Amount               int64          `json:"amount" binding:"required"`
	Metadata             map[string]any `json:"metadata,omitempty"`
}

// FXConvertRequest defines the payload for POST /v1/fx-convert.
type FXConvertRequest struct {
	SourceAccountID      uuid.UUID      `json:"source_account_id" binding:"required"`
	DestinationAccountID uuid.UUID      `json:"destination_account_id" binding:"required"`
	Amount               int64          `json:"amount" binding:"required"`
	Metadata             map[string]any `json:"metadata,omitempty"`
}

// FXQuote holds exact decimal conversion details without floating-point arithmetic.
type FXQuote struct {
	SourceCurrency Currency        `json:"source_currency"`
	TargetCurrency Currency        `json:"target_currency"`
	Rate           decimal.Decimal `json:"rate"`
	SourceAmount   int64           `json:"source_amount"`
	TargetAmount   int64           `json:"target_amount"`
}

// TransferResponse is returned by POST /v1/transfers and POST /v1/fx-convert.
type TransferResponse struct {
	Transaction  Transaction `json:"transaction"`
	SourceID     uuid.UUID   `json:"source_account_id"`
	DestID       uuid.UUID   `json:"destination_account_id"`
	SourceAmount int64       `json:"source_amount"`
	TargetAmount int64       `json:"target_amount"`
	SourceCurr   Currency    `json:"source_currency"`
	TargetCurr   Currency    `json:"target_currency"`
	FXRate       string      `json:"fx_rate,omitempty"`
}

// TransactionCompletedEvent is emitted to Kafka/Redpanda on ledger commit.
type TransactionCompletedEvent struct {
	EventID              uuid.UUID       `json:"event_id"`
	EventType            string          `json:"event_type"`
	TransactionID        uuid.UUID       `json:"transaction_id"`
	TransactionType      TransactionType `json:"transaction_type"`
	IdempotencyKey       string          `json:"idempotency_key"`
	SourceAccountID      uuid.UUID       `json:"source_account_id"`
	DestinationAccountID uuid.UUID       `json:"destination_account_id"`
	SourceCurrency       Currency        `json:"source_currency"`
	TargetCurrency       Currency        `json:"target_currency"`
	SourceAmount         int64           `json:"source_amount"`
	TargetAmount         int64           `json:"target_amount"`
	FXRate               string          `json:"fx_rate,omitempty"`
	OccurredAt           time.Time       `json:"occurred_at"`
	Metadata             map[string]any  `json:"metadata,omitempty"`
}

// Webhook represents a merchant callback registration.
type Webhook struct {
	ID         uuid.UUID `json:"id"`
	MerchantID string    `json:"merchant_id"`
	URL        string    `json:"url"`
	Secret     string    `json:"-"`
	Active     bool      `json:"active"`
	CreatedAt  time.Time `json:"created_at"`
}

// RegisterWebhookRequest defines the payload for POST /v1/webhooks.
type RegisterWebhookRequest struct {
	MerchantID string `json:"merchant_id" binding:"required"`
	URL        string `json:"url" binding:"required"`
	Secret     string `json:"secret" binding:"required"`
}

// WebhookDelivery tracks delivery attempts and DLQ status.
type WebhookDelivery struct {
	ID            uuid.UUID       `json:"id"`
	EventID       uuid.UUID       `json:"event_id"`
	WebhookID     *uuid.UUID      `json:"webhook_id,omitempty"`
	TransactionID *uuid.UUID      `json:"transaction_id,omitempty"`
	TargetURL     string          `json:"target_url"`
	Payload       json.RawMessage `json:"payload"`
	Attempts      int             `json:"attempts"`
	Status        string          `json:"status"`
	LastError     string          `json:"last_error"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}
