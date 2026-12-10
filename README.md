# Multi-Currency Ledger & Payment Gateway Service

A production-grade double-entry **Multi-Currency Ledger & Payment Gateway Service** written in Go (`1.23+`) with strict integer minor-unit accounting, deterministic deadlock-free PostgreSQL row locking, Redis idempotency & sliding-window rate limiting, atomic cross-currency FX swaps via treasury accounts, and Kafka/Redpanda asynchronous HMAC-SHA256 webhook delivery with Dead Letter Queue (DLQ) support.

---

## Architecture

```mermaid
flowchart LR
    Client["Client / Merchant"] -->|HTTP + Idempotency-Key| Gin["Gin HTTP API\n(RateLimit + Idempotency)"]
    Gin -->|Sliding Window Lua\n24h Response Cache| Redis[("Redis 7")]
    Gin -->|ACID Tx + Sorted\nSELECT FOR UPDATE| PG[("PostgreSQL 16\nDouble-Entry Ledger")]
    Gin -->|transaction.completed| Kafka["Redpanda / Kafka"]
    Kafka -->|Consume Events| Worker["Webhook Worker"]
    Worker -->|Lookup + Audit| PG
    Worker -->|HMAC-SHA256 POST\n3x Exp Backoff| Merchant["Merchant Webhook URL"]
    Worker -->|Exhausted Retries| DLQ["DLQ Table & Topic\n(transaction.completed.dlq)"]
```

### Core Guarantees
- **Zero Floating-Point Currency Math:** All balances and ledger amounts use `int64` minor units (fils/cents/paise); FX calculations use `shopspring/decimal`.
- **Double-Entry Zero-Sum Invariant:** Every `DEPOSIT`, `TRANSFER`, and `FX_SWAP` creates balanced signed `ledger_entries` summing strictly to `0` per currency within a single ACID transaction.
- **Deadlock Prevention:** Participating `account.id` UUIDs (including system `TREASURY` and `CLEARING` accounts) are deduplicated and sorted lexicographically ascending before acquiring `SELECT ... FOR UPDATE` row locks.
- **24h Redis Idempotency:** Required `Idempotency-Key` on `POST /v1/transfers` and `POST /v1/fx-convert`. Replays exact cached responses on retry (`X-Idempotent-Replayed: true`) and returns `409 Conflict` if reused with a different payload.
- **Async Signed Webhooks & DLQ:** `transaction.completed` events are signed with `HMAC-SHA256` (`X-Ledger-Signature`), retried up to 3 times with exponential backoff, and routed to `webhook_deliveries` (`status = 'DLQ'`) and `transaction.completed.dlq` on permanent failure.

---

## Quick Start

### 1. Start All Services (PostgreSQL 16, Redis 7, Redpanda, Migrations, API)
```bash
docker compose up -d --build
```

Verify health:
```bash
curl -s http://localhost:8080/health | jq .
```

### 2. Run Locally Against Docker Dependencies
```bash
make deps
make run
```

---

## API Usage (`curl` Examples)

### Create Multi-Currency Wallets
```bash
# Create AED wallet with 500.00 AED (50000 fils)
curl -s -X POST http://localhost:8080/v1/accounts \
  -H "Content-Type: application/json" \
  -d '{"user_id":"alice","currency":"AED","initial_balance":50000}' | jq .

# Create second AED wallet and a USD wallet
curl -s -X POST http://localhost:8080/v1/accounts \
  -H "Content-Type: application/json" \
  -d '{"user_id":"bob","currency":"AED","initial_balance":10000}' | jq .

curl -s -X POST http://localhost:8080/v1/accounts \
  -H "Content-Type: application/json" \
  -d '{"user_id":"charlie","currency":"USD","initial_balance":0}' | jq .
```

### Same-Currency Transfer (Idempotent)
```bash
curl -i -X POST http://localhost:8080/v1/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: transfer-001" \
  -d '{
    "source_account_id": "<ALICE_AED_UUID>",
    "destination_account_id": "<BOB_AED_UUID>",
    "amount": 15000,
    "metadata": {"invoice": "INV-1001"}
  }'
```

### Cross-Currency FX Conversion (`AED` -> `USD`)
```bash
curl -i -X POST http://localhost:8080/v1/fx-convert \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: fx-001" \
  -d '{
    "source_account_id": "<ALICE_AED_UUID>",
    "destination_account_id": "<CHARLIE_USD_UUID>",
    "amount": 10000
  }'
```

### Get Balance & Ledger Audit Trail
```bash
curl -s http://localhost:8080/v1/accounts/<ALICE_AED_UUID>/balance | jq .
```

### Register Merchant Webhook
```bash
curl -s -X POST http://localhost:8080/v1/webhooks \
  -H "Content-Type: application/json" \
  -d '{
    "merchant_id": "acme-store",
    "url": "https://example.com/webhooks/ledger",
    "secret": "whsec_super_secret"
  }' | jq .
```

---

## Testing & Load Testing

### Run Unit & Integration Tests (with Go Race Detector)
```bash
make deps
go test -v -race ./...
```

### Run `k6` Load Test
```bash
k6 run scripts/load_test.js
```
