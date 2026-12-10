package domain

import "errors"

var (
	ErrAccountNotFound       = errors.New("account not found")
	ErrInsufficientFunds     = errors.New("insufficient funds")
	ErrInvalidCurrency       = errors.New("unsupported currency; allowed: AED, USD, EUR, INR")
	ErrCurrencyMismatch      = errors.New("account currencies do not match for same-currency transfer")
	ErrSameCurrencyFX        = errors.New("source and destination currencies must differ for fx conversion")
	ErrSameAccountTransfer   = errors.New("source and destination accounts must be different")
	ErrInvalidAmount         = errors.New("amount must be strictly positive minor units")
	ErrConvertedAmountZero   = errors.New("converted target amount rounds to zero minor units")
	ErrDuplicateIdempotency  = errors.New("duplicate idempotency key")
	ErrIdempotencyConflict   = errors.New("idempotency key reused with a different request payload")
	ErrIdempotencyInFlight   = errors.New("request with this idempotency key is already in progress")
	ErrMissingIdempotencyKey = errors.New("Idempotency-Key header is required")
	ErrRateLimitExceeded     = errors.New("rate limit exceeded")
	ErrInvalidWebhook        = errors.New("invalid webhook registration payload")
)
