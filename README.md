# payments-lab

[Русская версия](README.ru.md)

A reference payment core written in Go 1.23: `authorize → capture` payments and
refunds with idempotency, double-entry ledger, transactional outbox → RabbitMQ
with retry/DLQ, HMAC webhooks, and CSV provider statement reconciliation.

> All passwords, keys, and secrets in this repository are demo values
> (`payments`, `demo`, `demo-webhook-secret`). Do not use them in production.

## Quick start

Requires Docker Engine + Compose v2, `make`, `bash`, `curl`, `python3`.

```bash
docker compose up -d --build        # stack: postgres, redis, rabbitmq, migrate, api, worker, mock-webhook
curl -s http://localhost:8080/healthz
curl -s http://localhost:8080/readyz
make demo                           # full §16 scenario, recreates the stack and writes docs/demo.log
make down                           # stop; make clean — stop and remove data
```

Port overrides: `API_PORT`, `POSTGRES_PORT`, `REDIS_PORT`, `RABBITMQ_PORT`,
`RABBITMQ_MANAGEMENT_PORT`, `MOCK_WEBHOOK_PORT`, `WORKER_METRICS_PORT`.
RabbitMQ UI: <http://localhost:15672> (`payments` / `payments`).

CLI reconciliation: `docker compose --profile tools run --rm recon`.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|"HTTP + X-Api-Key"| API[cmd/api]
    API -->|"SQL tx: data + outbox"| PG[(PostgreSQL 16)]
    API -->|"rate-limit"| R[(Redis 7)]
    API -->|"redrive"| MQ[(RabbitMQ 3.13)]
    W[cmd/worker] -->|"relay: SKIP LOCKED + confirms"| PG
    W -->|"publish events"| MQ
    MQ -->|"webhooks + retry/DLQ"| W
    W -->|"HMAC POST /hook"| H[cmd/mock-webhook]
    W -->|"expiry, cleanup keys"| PG
    CLI[cmd/recon] --> PG
```

- `cmd/api` — REST API, idempotent commands, ledger/DLQ/reconciliation,
  `/healthz`, `/readyz`, `/metrics`.
- `cmd/worker` — outbox relay, consumer with retry/DLQ, payment expiry,
  idempotency key cleanup, `/metrics` and `/healthz` on `WORKER_METRICS_PORT`.
- `cmd/migrate` — one-shot migrations; `cmd/recon` — reconciliation CLI;
  `cmd/mock-webhook` — webhook receiver with `FAIL_FIRST_N` and admin endpoints.
- `internal/domain` — money, fees, state machine, ledger rules, events;
  `internal/store` — PostgreSQL transactions; `internal/outbox` — relay/consumer;
  `internal/queue` — RabbitMQ client and topology; `internal/httpapi` — router,
  middleware, handlers; `internal/metrics` — Prometheus.

## Database schema

```mermaid
erDiagram
    accounts ||--o{ payments : merchant_id / customer_id
    payments ||--o{ refunds : payment_id
    payments ||--o{ journal_transactions : payment_id
    journal_transactions ||--|{ journal_entries : journal_id
    ledger_accounts ||--o{ journal_entries : account_id
    reconciliation_batches ||--|{ reconciliation_items : batch_id

    accounts { uuid id PK; text owner_type; text currency }
    payments { uuid id PK; bigint amount_minor; text status; text provider_ref UK; jsonb metadata }
    refunds { uuid id PK; uuid payment_id FK; bigint amount_minor; text status; text external_ref UK }
    ledger_accounts { uuid id PK; text code; char3 currency }
    journal_transactions { uuid id PK; uuid payment_id FK; text kind; text idempotency_key UK }
    journal_entries { bigint id PK; uuid journal_id FK; uuid account_id FK; text direction; bigint amount_minor }
    idempotency_keys { text scope PK; text key PK; text request_hash; smallint status; jsonb response_body; timestamptz expires_at }
    outbox { bigint id PK; uuid event_id UK; text event_type; jsonb payload; timestamptz published_at; int attempts; bool dead }
    processed_events { uuid event_id PK; text consumer PK }
    consumer_dlq { uuid event_id PK; text consumer; jsonb payload; int attempts }
    reconciliation_batches { uuid id PK; date period_from; date period_to; text file_hash UK }
    reconciliation_items { bigint id PK; uuid batch_id FK; text external_ref; text classification; bigint amount_minor }
```

Key constraints: unique `payments.provider_ref`, `refunds.external_ref`,
`refunds(payment_id, idempotency_key)`, `ledger_accounts(code, currency)`,
`reconciliation_batches.file_hash`; append-only triggers on
`journal_entries`/`journal_transactions`; a deferred trigger verifies
`sum(debit) == sum(credit)` for each journal on commit.

## Configuration

`DATABASE_URL` is required. Main variables (full list and defaults in
[`.env.example`](.env.example)):

| Variable | Default | Purpose |
|---|---|---|
| `API_KEYS` | `demo` | Comma-separated API keys (`X-Api-Key`) |
| `FEE_BPS` | `300` | Capture fee in basis points |
| `MAX_AMOUNT_MINOR` | `100000000` | Maximum payment amount |
| `ALLOWED_CURRENCIES` | `RUB,USD,EUR` | Currency whitelist |
| `IDEMPOTENCY_TTL` | `24h` | Idempotency key TTL |
| `PAYMENT_TTL` | `15m` | `authorized` → `expired` TTL |
| `OUTBOX_MAX_ATTEMPTS` | `5` | Publish attempts before dead |
| `CONSUMER_MAX_ATTEMPTS` | `5` | Webhook delivery attempts before DLQ |
| `RATE_LIMIT_RPS` | `100` | Fixed-window limit per API key (Redis) |
| `WEBHOOK_URL` / `WEBHOOK_SECRET` | `http://mock-webhook:9000/hook` / `demo-webhook-secret` | Webhook consumer |

Also supported: `REDIS_URL`, `RABBITMQ_URL`, `RETRY_BASE_DELAY`,
`EXPIRY_INTERVAL`, `OUTBOX_POLL_INTERVAL`, `IDEMPOTENCY_CLEANUP_INTERVAL`,
`FAIL_FIRST_N`, `LOG_LEVEL`, `MIGRATE_ON_START`, `WORKER_METRICS_PORT`, `PORT`.

## API

Base URL: `http://localhost:8080`. `/v1/*` require `X-Api-Key`; `/healthz`,
`/readyz`, `/metrics` are public. Errors use a unified JSON envelope (including
JSON 404/405):

```json
{"error":{"code":"insufficient_funds","message":"refund 7000 exceeds remaining 6000","request_id":"7f0c1d3e-..."}}
```

Codes: `validation_error` (400), `unauthorized` (401), `not_found` /
`account_not_found` / `payment_not_found` (404), `method_not_allowed` (405),
`invalid_state_transition` / `insufficient_funds` / `idempotency_in_progress` /
`idempotency_key_reused` (409), `idempotency_conflict` (422), `rate_limited`
(429), `not_ready` / `broker_unavailable` (503), `internal_error` (500).
`X-Request-Id` ≤128 printable ASCII or UUID; JSON body ≤1 MiB; unknown fields
are rejected.

| Method and path | Purpose |
|---|---|
| `GET /healthz`, `GET /readyz`, `GET /metrics` | Liveness, readiness (PostgreSQL), metrics |
| `POST /v1/accounts`, `GET /v1/accounts/{id}` | Account and ledger balance |
| `POST /v1/payments`, `GET /v1/payments/{id}` | Authorize (`Idempotency-Key` required) and fetch |
| `POST /v1/payments/{id}/capture`, `/cancel` | Full capture / cancel (no body or key) |
| `POST /v1/payments/{id}/refund` | Refund (`Idempotency-Key` required) |
| `GET /v1/payments/{id}/ledger` | Payment journals |
| `GET /v1/ledger/trial-balance`, `/v1/ledger/accounts/{id}/entries` | Trial balance and account entries |
| `POST /v1/reconciliations`, `GET /v1/reconciliations/{id}` | CSV reconciliation and report (`examples_limit` 1..50) |
| `GET /v1/dlq`, `POST /v1/dlq/{event_id}/redrive` | DLQ and redrive |

Examples:

```bash
API=http://localhost:8080; KEY=demo

curl -sS -X POST "$API/v1/accounts" -H "X-Api-Key: $KEY" -H 'Content-Type: application/json' \
  -d '{"owner_type":"merchant","currency":"RUB"}'
curl -sS -X POST "$API/v1/payments" -H "X-Api-Key: $KEY" -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: pay-demo-1' \
  -d "{\"merchant_id\":\"$MERCHANT\",\"customer_id\":\"$CUSTOMER\",\"amount_minor\":10000,\"currency\":\"RUB\"}"
curl -sS -X POST "$API/v1/payments/$PAYMENT/capture" -H "X-Api-Key: $KEY"
curl -sS -X POST "$API/v1/payments/$PAYMENT/refund" -H "X-Api-Key: $KEY" \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: refund-demo-1' \
  -d '{"amount_minor":4000,"reason":"partial"}'
curl -sS "$API/v1/payments/$PAYMENT/ledger" -H "X-Api-Key: $KEY"
curl -sS "$API/v1/ledger/trial-balance" -H "X-Api-Key: $KEY"
curl -sS -X POST "$API/v1/reconciliations" -H "X-Api-Key: $KEY" \
  -F "file=@testdata/statement.csv" -F "period_from=2026-12-17" -F "period_to=2026-12-17"
curl -sS "$API/v1/dlq?limit=50&offset=0" -H "X-Api-Key: $KEY"
```

Full contract: [`api/openapi.yaml`](api/openapi.yaml).

## Idempotency

- `Idempotency-Key` (1..255) is required for `POST /v1/payments` and
  `POST /v1/payments/{id}/refund`; scope is `METHOD + " " + path`.
- Hash: SHA-256 of canonical JSON (`UseNumber`, sorted keys, no whitespace).
- Key insert, business operation, and response storage (2xx only) run in one
  transaction; on error the key is not stored.
- Replaying the same body returns the stored HTTP status and exact body and
  increments `idempotent_replays_total`; a different hash → `422`.
- While the operation is `in_progress`, the request polls for up to 2s, then
  returns `409 idempotency_in_progress`.
- Keys live for `IDEMPOTENCY_TTL`; after expiry a payment is created anew (with
  a derived unique `provider_ref` if the original is taken). For refunds
  `(payment_id, idempotency_key)` is unique forever → `409
  idempotency_key_reused`.
- `provider_ref = "pay_" + hex(sha256("payment:" + idempotency_key))[:16]` (first
  use); `external_ref = "ref_" + hex(sha256("refund:" + provider_ref + ":" +
  refund_key))[:16]`.

## Payments, refunds, fees

- Amounts are `int64` minor units; currencies from `ALLOWED_CURRENCIES`.
- Statuses: `authorized`, `captured`, `partially_refunded`, `refunded`,
  `canceled`, `expired`, `failed`. Transitions: `authorized → captured |
  canceled | expired | failed`, `captured → partially_refunded | refunded`,
  `partially_refunded → partially_refunded | refunded`; otherwise `409`.
- Partial capture is unsupported. `capture`/`cancel` take no body or key; repeat
  → `409`. `authorized` older than `PAYMENT_TTL` → `expired` + event.
- Fee: `fee = (amount * FEE_BPS + 5000) / 10000` (half-up, overflow-checked),
  fixed at capture and not refunded.
- Refund body: `{"amount_minor"?: int, "reason"?: string}`; omitted
  `amount_minor` refunds the remaining amount; excess → `409 insufficient_funds`;
  status is always `succeeded`.

## Ledger

- Accounts are created lazily: `provider_clearing`, `fee_revenue`,
  `merchant_payable:{account_id}`, `customer_receivable:{account_id}`; unique by
  `(code, currency)`.
- Capture: `Dr provider_clearing / Cr merchant_payable` for the amount and (if
  `fee > 0`) `Dr merchant_payable / Cr fee_revenue` for the fee.
- Refund: `Dr merchant_payable / Cr provider_clearing`.
- Balance: merchant `credit - debit`, customer `debit - credit`.
- `GET /v1/ledger/trial-balance` returns per-currency totals and `balanced`;
  `GET /v1/ledger/accounts/{id}/entries` returns entries with `limit`/`offset`.

## Outbox, RabbitMQ, consumer, DLQ

- Events `payment.captured`, `refund.created`, `payment.canceled`,
  `payment.expired` are written to `outbox` in the same transaction as the
  payment/ledger change.
- Relay: batch up to 100 due rows via `FOR UPDATE SKIP LOCKED`, publish to
  `payments.events` (rk `webhook`) with publisher confirm; success → `published_at`.
  Failure → `attempts`, `last_error`, backoff `base * 2^(attempts-1)` ±20%
  (up to 5 min); after `OUTBOX_MAX_ATTEMPTS` → `dead=true` and copy to `payments.dlq`.
- Topology: `payments.webhooks` (DLX `payments.dlx`), TTL retry queues
  `payments.retry.<delay>ms` (base × 2^k, k=0..4), `payments.dlq`.
- Consumer: prefetch=1, manual ack, `processed_events` check, POST to
  `WEBHOOK_URL` with `X-Event-Id`, `X-Event-Type`, `X-Event-Timestamp`,
  `X-Signature: sha256=<HMAC_SHA256(secret, timestamp + "." + body)>`.
  2xx → `processed_events` + ack; failure → retry with `x-attempt`; after the
  limit → `consumer_dlq` + `payments.dlq`.
- `GET /v1/dlq` merges dead outbox rows and `consumer_dlq`;
  `POST /v1/dlq/{event_id}/redrive` resets outbox or republishes a consumer
  event (if RabbitMQ is unavailable → `503` without deleting the row).
- API does not depend on RabbitMQ: events accumulate in outbox; `/readyz` checks
  PostgreSQL only.

## Reconciliation

`POST /v1/reconciliations` accepts `multipart/form-data` with `file` and optional
`period_from`/`period_to` (`YYYY-MM-DD`, default today UTC). CSV:
`external_ref,type,amount_minor,currency,occurred_at,status`
(`type ∈ payment|refund`, `status ∈ succeeded|failed`, RFC3339, amount > 0).

Classification precedence: `duplicate_in_statement` → `missing_in_internal` →
`status_mismatch` → `amount_mismatch` → `matched`; additionally
`missing_in_provider` — settled records in the period absent from CSV.
Idempotency by file SHA-256: re-upload returns `200` with the same `id`, a new
file returns `201`. Report: `summary`, `items_total`, `examples`
(`examples_limit` 1..50, default 5).

Fixture `testdata/statement.csv` (6 payments + 1 refund): `matched=4`,
`duplicate=1`, `missing_in_internal=1`, `missing_in_provider=1`,
`amount_mismatch=1`, `status_mismatch=1`, `items_total=9`. In `make demo` an
extra payment and refund from steps 2–4 → `items_total=11`,
`missing_in_provider=3`.

## Metrics, health, logs

Metrics: `payments_total{status}`, `refunds_total`,
`idempotent_replays_total`, `outbox_attempts_total`,
`http_request_duration_seconds`, `outbox_lag_seconds`, `dlq_size`. API serves
`/metrics` (lag/dlq via DB collector), worker serves its own on
`WORKER_METRICS_PORT`. Logs are JSON `slog` with `request_id` and domain IDs.
`/readyz` returns `503 not_ready` if PostgreSQL is unavailable. SIGTERM/SIGINT:
API waits up to 10s for in-flight requests, worker has a 10s overall deadline;
verify with `make check-shutdown`.

## Tests and checks

```bash
export TEST_DATABASE_URL='postgres://payments:payments@localhost:5432/payments_lab?sslmode=disable'
export TEST_RABBITMQ_URL='amqp://payments:payments@localhost:5672/'
export TEST_REDIS_URL='redis://localhost:6379/0'
go test -race ./...
go test -race -coverprofile=domain.cover.out ./internal/domain
go vet ./... && staticcheck ./...
docker run --rm -v "$PWD":/work -w /work node:20-alpine npx --yes @redocly/cli@1.25.0 lint api/openapi.yaml
make check-shutdown
```

`internal/domain` coverage: 97.0% (threshold ≥80%). Integration tests run
against real PostgreSQL/RabbitMQ/Redis and cover all §12 cases: lifecycle,
concurrent refunds and idempotency, ledger/trial balance, outbox and rollback,
retry/DLQ/redrive, reconciliation, API errors, rate-limit, mock-webhook.

## Demo scenario

`make demo` recreates the stack, waits for health, verifies idempotency and 50
parallel requests, capture 10000 + fee 300 + partial refund 4000 + `409` on
excess, ledger/trial balance, reconciliation of all 6 classes, DLQ/redrive
without duplicates, and prints metrics. Full transcript:
[`docs/demo.log`](docs/demo.log).

## Trade-offs

- **Outbox vs dual write:** writing to DB and publishing to MQ is non-atomic;
  outbox in the same transaction as business data gives at-least-once delivery
  at the cost of latency up to `OUTBOX_POLL_INTERVAL` and requires an idempotent
  consumer.
- **`FOR UPDATE SKIP LOCKED`:** multiple relays claim distinct batches without
  blocking each other; strict per-aggregate event ordering is not guaranteed.
- **At-least-once + idempotent consumer:** `processed_events` and mock-webhook
  deduplication prevent duplicate effects; retry via TTL queues, then DLQ.
- **At 10k RPS:** stateless API behind LB, partition `outbox` and
  `journal_entries`, larger batches/parallel relays or Kafka, ledger archives and
  balance snapshots, read replicas/OLAP for reports and reconciliation, token
  bucket/Lua rate limiting, multiple webhook queues.
- **Go vs Python:** Go 1.23 was chosen — one static binary per process, explicit
  pgx transactions, `net/http` without a framework, low overhead.

## Limitations

- Demo auth: shared `X-Api-Key` without RBAC/OAuth/TLS.
- No real provider, no partial capture, no API transition to `failed`.
- Single webhook URL and consumer, no per-merchant settings.
- Fixed-window Redis rate limit, fail-open when Redis is unavailable.
- Manual CSV-only reconciliation (API/CLI), file ≤10 MiB.
- Basic metrics without OpenTelemetry/Grafana/alerts.
- Docker Compose is for local/demo use, not production.

## License

MIT — [`LICENSE`](LICENSE).
