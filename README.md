# LedgerCore

LedgerCore is a small bank-style backend for keeping track of money in different currencies.

It lets you open wallets, move money between them, exchange one currency for another, and notify a merchant's website when a payment finishes. Every movement of money is recorded twice (once as a debit and once as a credit) so the books always balance. It also includes a web dashboard, so you can try everything in a browser without writing any code.

**Good to know:** this is a sandbox project. Exchange rates are fixed test values and no real money is involved.

---

## What you can do

- Open wallets in **AED, USD, EUR and INR**.
- Send money between two wallets that use the same currency.
- Exchange money between wallets that use different currencies.
- Look at the full history of every wallet.
- Check that the books balance, globally and per currency.
- Register a merchant webhook and see how deliveries succeed, retry, or fail.
- Run many transfers at the same time and confirm nothing is lost.
- Do all of the above from the built-in dashboard or with plain HTTP requests.

---

## How it works, in plain words

### Money is stored in the smallest unit

Computers make rounding mistakes with decimals like `0.10 + 0.20`. To avoid that, the system never stores `500.00 AED`. It stores `50000`, meaning 50000 fils (the smallest unit of a dirham). Cents and paise work the same way. All math is done with whole numbers, so amounts are always exact.

When you send `"amount": 15000`, you are sending 150.00 in that currency.

### Every transaction has two sides

A ledger is a list of money movements. In double-entry bookkeeping, every movement is written down twice:

- one line says where the money came from (a negative amount), and
- one line says where it went (a positive amount).

The two lines always add up to zero. This is how the system proves that no money was created or lost. A transfer, a deposit and a currency exchange all follow this rule.

### There are two kinds of system wallets

Besides customer wallets, the database has two internal wallets per currency:

- **Treasury** – holds the extra money used for currency exchanges.
- **Clearing** – balances the books when a new wallet is funded with an opening balance.

You will see these in the dashboard's "Treasury & Rates" tab. They belong to the system, not to a customer.

### Repeating a request is safe

Networks fail. A merchant might send the same payment request twice because they never saw the first response. To protect against charging twice, every transfer and exchange must include an `Idempotency-Key` header.

- The first request is processed and its response is saved for 24 hours.
- A repeat with the same key returns the saved response, with `X-Idempotent-Replayed: true`.
- A repeat with the same key but a different request body is rejected with `409 Conflict`.

### Transfers do not get stuck

Two transfers in opposite directions at the same time could normally lock each other. The system avoids this by always sorting the wallet IDs before locking them, so every request locks wallets in the same order.

### Webhooks retry, then give up

When a payment finishes, the API publishes an event to Kafka/Redpanda. A background worker sends a signed HTTP `POST` to every active merchant URL.

- Each request is signed with `HMAC-SHA256` using the merchant's secret.
- The signature is sent in the `X-Ledger-Signature` header as `sha256=<hex>`.
- A failed delivery is tried up to 3 times, waiting longer each time (exponential backoff).
- If all attempts fail, the delivery is marked `DLQ` and a copy is published to the `transaction.completed.dlq` topic.

---

## How the parts fit together

```mermaid
flowchart LR
    Client["Your app or the dashboard"] -->|HTTP| API["LedgerCore API"]
    API -->|rate limits and saved responses| Redis[("Redis")]
    API -->|money movements| Postgres[("PostgreSQL")]
    API -->|payment finished events| Kafka["Kafka / Redpanda"]
    Kafka --> Worker["Webhook sender"]
    Worker -->|signed POST| Merchant["Merchant website"]
    Worker -->|after 3 failures| DLQ["Dead letter queue"]
    Worker -->|delivery history| Postgres
```

| Part | Job |
| --- | --- |
| **API** | Accepts requests, checks them, and runs transfers. |
| **PostgreSQL** | Stores wallets, transactions and ledger lines. |
| **Redis** | Remembers recent requests and counts requests for rate limiting. |
| **Kafka / Redpanda** | Carries payment events from the API to the webhook sender. |
| **Webhook sender** | Delivers events to merchant websites and records the result. |
| **Dashboard** | A web page for trying everything by hand. |

---

## Before you start

You need:

- **Docker Desktop** (or Docker Engine with Compose).
- These ports free on your machine: **8080, 5432, 6380, 9092**.

Optional, if you want to run the code directly or run tests:

- **Go 1.26 or newer**
- **k6** (for the load test)

---

## Start everything

From the project folder:

```bash
docker compose up -d --build
```

This starts PostgreSQL, Redis, Redpanda, runs the database migrations, and builds and starts the API. The first build takes a few minutes; later builds are fast.

Open the dashboard:

**http://localhost:8080/dashboard**

Check that everything is healthy:

```bash
curl -s http://localhost:8080/health
```

You should see each dependency marked `up`:

```json
{
  "status": "healthy",
  "dependencies": { "postgres": "up", "redis": "up", "kafka": "up" }
}
```

### What is running

| Service | Address on your machine | What it is |
| --- | --- | --- |
| API and dashboard | `http://localhost:8080` | The application |
| PostgreSQL | `localhost:5432` | The database |
| Redis | `localhost:6380` | Cache and counters |
| Redpanda (Kafka) | `localhost:9092` | Event stream |

The database tables are created automatically. Two migrations run at startup: one creates the schema, the other creates the system Treasury and Clearing wallets.

If you want to start over with an empty database:

```bash
docker compose down -v
docker compose up -d --build
```

---

## Using the dashboard

Open **http://localhost:8080/dashboard**. The left sidebar has five tabs:

1. **Wallets & Activity** – browse customer wallets, search by owner or currency, create a new wallet, and read the ledger history of the selected wallet.
2. **Send & Exchange** – send a same-currency transfer or a cross-currency exchange, then inspect the exact HTTP status, headers and JSON that came back.
3. **Concurrency Test** – fire 10, 20 or 40 opposite transfers at the same time and check that the total balance is unchanged afterwards.
4. **Notifications & Retries** – register a merchant webhook, add built-in demo receivers, and watch delivery attempts. The demo failing receiver always returns an error, so you can see retries and the dead letter queue.
5. **Treasury & Rates** – see the internal Treasury and Clearing wallets and the fixed exchange rates.

Two buttons in the sidebar:

- **Seed Demo Wallets** – creates a few wallets with starting balances so you have something to play with.
- **Refresh Data** – reloads everything from the API.

The dashboard resizes itself to your window. Each list shows as many wallets, ledger rows or delivery records as fit on screen, and the numbers change when you resize the window.

---

## API guide

The base address is `http://localhost:8080`.

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/dashboard` | The web dashboard |
| `GET` | `/health` | Health of the database, cache and event stream |
| `POST` | `/v1/accounts` | Create a wallet |
| `GET` | `/v1/accounts` | List the 100 most recent wallets |
| `GET` | `/v1/accounts/:id/balance` | One wallet plus its ledger history |
| `GET` | `/v1/conservation` | Net total per currency (should be zero) |
| `GET` | `/v1/fx-rates` | Current test exchange rates |
| `POST` | `/v1/transfers` | Send money in the same currency |
| `POST` | `/v1/fx-convert` | Exchange one currency for another |
| `GET` | `/v1/webhooks` | Registered webhooks and recent deliveries |
| `POST` | `/v1/webhooks` | Register a merchant webhook |

### Rules to remember

- Amounts are always whole numbers in the smallest unit. `15000` means `150.00`.
- Wallets only support `AED`, `USD`, `EUR` and `INR`.
- `/v1/transfers` and `/v1/fx-convert` require an `Idempotency-Key` header.
- A transfer needs two different wallets that use the same currency.
- An exchange needs two different wallets that use different currencies.
- Customers cannot spend more than their balance.

### Create wallets

```bash
# Alice: 500.00 AED
curl -s -X POST http://localhost:8080/v1/accounts \
  -H "Content-Type: application/json" \
  -d '{"user_id":"alice","currency":"AED","initial_balance":50000}'

# Bob: 100.00 AED
curl -s -X POST http://localhost:8080/v1/accounts \
  -H "Content-Type: application/json" \
  -d '{"user_id":"bob","currency":"AED","initial_balance":10000}'

# Charlie: 0.00 USD
curl -s -X POST http://localhost:8080/v1/accounts \
  -H "Content-Type: application/json" \
  -d '{"user_id":"charlie","currency":"USD","initial_balance":0}'
```

Each call returns the new wallet, including its `id`. Copy those IDs for the next steps.

Creating a wallet with an opening balance also writes a matching ledger entry against the system Clearing wallet, so the books stay balanced.

### Send money in the same currency

```bash
curl -i -X POST http://localhost:8080/v1/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: transfer-001" \
  -d '{
    "source_account_id": "<ALICE_AED_ID>",
    "destination_account_id": "<BOB_AED_ID>",
    "amount": 15000,
    "metadata": {"invoice": "INV-1001"}
  }'
```

Send the exact same request again and the saved response comes back instead of moving more money. The response includes `X-Idempotent-Replayed: true`.

### Exchange one currency for another

```bash
curl -i -X POST http://localhost:8080/v1/fx-convert \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: fx-001" \
  -d '{
    "source_account_id": "<ALICE_AED_ID>",
    "destination_account_id": "<CHARLIE_USD_ID>",
    "amount": 10000
  }'
```

The exchange uses the Treasury wallets to hold the difference between the two currencies. The response contains the rate that was used.

### Read a wallet and its history

```bash
curl -s "http://localhost:8080/v1/accounts/<ALICE_AED_ID>/balance?limit=50"
```

`limit` is optional. The default is 50 and the maximum is 200. The response contains the wallet and its `audit_trail` (its ledger lines, newest first).

### Check that the books balance

```bash
curl -s http://localhost:8080/v1/conservation
```

`net_by_currency` should show `0` for every currency. A non-zero value means entries do not add up and would be a bug.

### See the exchange rates

```bash
curl -s http://localhost:8080/v1/fx-rates
```

Rates are shown as units of each currency per 1.00 USD. They are fixed values for testing.

### Register a webhook

```bash
curl -s -X POST http://localhost:8080/v1/webhooks \
  -H "Content-Type: application/json" \
  -d '{
    "merchant_id": "acme-store",
    "url": "https://example.com/webhooks/ledger",
    "secret": "whsec_super_secret"
  }'
```

The secret is used to sign each delivery. It is never returned by the API.

Two built-in receivers are handy for testing without a real server:

```bash
# Always answers 200 OK
curl -s -X POST http://localhost:8080/v1/webhooks \
  -H "Content-Type: application/json" \
  -d '{"merchant_id":"demo-ok","url":"http://localhost:8080/v1/webhooks/demo-sink","secret":"whsec_demo"}'

# Always answers 500, so you can watch retries and the dead letter queue
curl -s -X POST http://localhost:8080/v1/webhooks \
  -H "Content-Type: application/json" \
  -d '{"merchant_id":"demo-fail","url":"http://localhost:8080/v1/webhooks/demo-fail","secret":"whsec_demo"}'
```

Send a payment afterwards, then open the dashboard's "Notifications & Retries" tab (or call `GET /v1/webhooks`) to see what happened.

### Status codes you may see

| Code | Meaning |
| --- | --- |
| `200` | Request worked |
| `201` | Wallet or payment created |
| `400` | Bad input, missing idempotency key, wrong currency, same wallet used twice |
| `404` | Wallet not found |
| `409` | Idempotency key reused with a different body, or a request with that key is still running |
| `422` | Not enough money in the source wallet |
| `429` | Too many requests; wait for the time in `Retry-After` |
| `503` | A dependency (Redis, database) is unavailable |
| `500` | Unexpected server error |

Useful response headers:

| Header | Meaning |
| --- | --- |
| `X-Idempotent-Replayed` | `true` when a saved response was returned |
| `X-RateLimit-Remaining` | Requests left in the current window |
| `Retry-After` | Seconds to wait after a `429` |

### Rate limits

Requests under `/v1` are limited to **120 requests per 60 seconds** per client. The client is identified by the `X-Client-ID` header if present, otherwise by IP address. The two built-in demo webhook receivers are outside this limit so they always answer.

---

## Configuration

The API reads these environment variables. Defaults work for local development.

| Variable | Default | Purpose |
| --- | --- | --- |
| `PORT` | `8080` | API port |
| `DATABASE_URL` | `postgres://ledger:ledger_secret@localhost:5432/ledger_db?sslmode=disable` | PostgreSQL connection |
| `REDIS_ADDR` | `localhost:6380` | Redis address |
| `REDIS_PASSWORD` | empty | Redis password |
| `REDIS_DB` | `0` | Redis database number |
| `KAFKA_BROKERS` | `localhost:9092` | Kafka/Redpanda addresses, comma separated |
| `KAFKA_TOPIC_COMPLETED` | `transaction.completed` | Topic for finished payments |
| `KAFKA_TOPIC_DLQ` | `transaction.completed.dlq` | Topic for failed deliveries |
| `KAFKA_CONSUMER_GROUP` | `ledger-webhook-worker` | Consumer group name |
| `RATE_LIMIT_REQUESTS` | `120` | Requests allowed per window |
| `RATE_LIMIT_WINDOW_SEC` | `60` | Window length in seconds |
| `WEBHOOK_MAX_ATTEMPTS` | `3` | Delivery attempts before DLQ |
| `WEBHOOK_BACKOFF_MS` | `500` | First retry delay in milliseconds (doubles each time) |

`docker-compose.yml` sets the same values for the containers, with `WEBHOOK_BACKOFF_MS=1000`.

---

## Running the API without Docker

Start only the dependencies in Docker:

```bash
make deps
```

Then run the API from source:

```bash
make run
```

These defaults point at the Docker services: PostgreSQL on `5432`, Redis on `6380` and Kafka on `9092`.

---

## Tests

### Unit and integration tests

The integration tests need PostgreSQL, Redis and Kafka running:

```bash
make deps
go test -v -race ./...
```

The race detector is enabled, which is useful here because the tests fire concurrent transfers on purpose.

### Load test

With the stack running and some wallets seeded:

```bash
k6 run scripts/load_test.js
```

Set `BASE_URL` if the API is somewhere else:

```bash
BASE_URL=http://localhost:8080 k6 run scripts/load_test.js
```

---

## Project layout

```
cmd/api/                  Program entry point (wiring, server startup, shutdown)
internal/config/          Environment variable loading
internal/domain/          Types, requests, responses and error values
internal/handler/         HTTP routes, middleware and the embedded dashboard
internal/repository/      SQL access (accounts, ledger, webhooks)
internal/service/         Business logic (transfers, FX, idempotency, rate limits, Kafka, webhooks)
migrations/               Database schema and system wallet seed data
scripts/                  k6 load test
tests/                    Integration tests
Dockerfile                Multi-stage build for the API image
docker-compose.yml        Local stack: PostgreSQL, Redis, Redpanda, migrations, API
Makefile                  Short commands for common tasks
```

---

## Troubleshooting

**The dashboard looks old after I edited it.**
The dashboard HTML is built into the API program. Rebuild and restart the API:

```bash
docker compose up -d --build api
```

**A port is already in use.**
Stop whatever is using `8080`, `5432`, `6380` or `9092`, or change the host port in `docker-compose.yml`.

**`/health` says `degraded`.**
Read the response to see which dependency is down, then check its container:

```bash
docker compose ps
docker compose logs --tail=50 api
```

**Everything is stuck or the data looks wrong.**
Start over with a clean database. This deletes all wallets and history:

```bash
docker compose down -v
docker compose up -d --build
```
