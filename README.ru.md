# payments-lab

[English version](README.md)

Референсное платёжное ядро на Go 1.23: платежи `authorize → capture` и возвраты
с идемпотентностью, двойная запись ledger, transactional outbox → RabbitMQ с
retry/DLQ, HMAC-webhook и сверка с CSV-стейтментом провайдера.

> Все пароли, ключи и секреты в репозитории демонстрационные (`payments`,
> `demo`, `demo-webhook-secret`). Не используйте их в продакшене.

## Быстрый старт

Нужны Docker Engine + Compose v2, `make`, `bash`, `curl`, `python3`.

```bash
docker compose up -d --build        # стек: postgres, redis, rabbitmq, migrate, api, worker, mock-webhook
curl -s http://localhost:8080/healthz
curl -s http://localhost:8080/readyz
make demo                           # полный сценарий §16, пересоздаёт стек и пишет docs/demo.log
make down                           # остановить; make clean — остановить и удалить данные
```

Override-порты: `API_PORT`, `POSTGRES_PORT`, `REDIS_PORT`, `RABBITMQ_PORT`,
`RABBITMQ_MANAGEMENT_PORT`, `MOCK_WEBHOOK_PORT`, `WORKER_METRICS_PORT`.
RabbitMQ UI: <http://localhost:15672> (`payments` / `payments`).

CLI-сверка: `docker compose --profile tools run --rm recon`.

## Архитектура

```mermaid
flowchart LR
    C[Client] -->|"HTTP + X-Api-Key"| API[cmd/api]
    API -->|"SQL tx: данные + outbox"| PG[(PostgreSQL 16)]
    API -->|"rate-limit"| R[(Redis 7)]
    API -->|"redrive"| MQ[(RabbitMQ 3.13)]
    W[cmd/worker] -->|"relay: SKIP LOCKED + confirms"| PG
    W -->|"publish events"| MQ
    MQ -->|"webhooks + retry/DLQ"| W
    W -->|"HMAC POST /hook"| H[cmd/mock-webhook]
    W -->|"expiry, cleanup keys"| PG
    CLI[cmd/recon] --> PG
```

- `cmd/api` — REST API, идемпотентные команды, ledger/DLQ/reconciliation,
  `/healthz`, `/readyz`, `/metrics`.
- `cmd/worker` — outbox relay, consumer с retry/DLQ, истечение платежей,
  очистка ключей идемпотентности, `/metrics` и `/healthz` на `WORKER_METRICS_PORT`.
- `cmd/migrate` — one-shot миграции; `cmd/recon` — CLI сверки;
  `cmd/mock-webhook` — получатель webhook с `FAIL_FIRST_N` и admin-эндпоинтами.
- `internal/domain` — деньги, комиссия, state machine, ledger-правила, события;
  `internal/store` — PostgreSQL-транзакции; `internal/outbox` — relay/consumer;
  `internal/queue` — RabbitMQ-клиент и topology; `internal/httpapi` — роутер,
  middleware, обработчики; `internal/metrics` — Prometheus.

## Схема БД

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

Ключевые ограничения: уникальные `payments.provider_ref`,
`refunds.external_ref`, `refunds(payment_id, idempotency_key)`,
`ledger_accounts(code, currency)`, `reconciliation_batches.file_hash`;
append-only триггеры на `journal_entries`/`journal_transactions`; deferred
trigger проверяет `sum(debit) == sum(credit)` каждого journal при коммите.

## Конфигурация

`DATABASE_URL` обязателен. Основные переменные (полный список и дефолты —
в [`.env.example`](.env.example)):

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `API_KEYS` | `demo` | API-ключи через запятую (`X-Api-Key`) |
| `FEE_BPS` | `300` | Комиссия при capture, basis points |
| `MAX_AMOUNT_MINOR` | `100000000` | Максимальная сумма платежа |
| `ALLOWED_CURRENCIES` | `RUB,USD,EUR` | Белый список валют |
| `IDEMPOTENCY_TTL` | `24h` | TTL ключей идемпотентности |
| `PAYMENT_TTL` | `15m` | TTL `authorized` до `expired` |
| `OUTBOX_MAX_ATTEMPTS` | `5` | Попыток публикации до dead |
| `CONSUMER_MAX_ATTEMPTS` | `5` | Попыток доставки webhook до DLQ |
| `RATE_LIMIT_RPS` | `100` | Fixed-window лимит на API-ключ (Redis) |
| `WEBHOOK_URL` / `WEBHOOK_SECRET` | `http://mock-webhook:9000/hook` / `demo-webhook-secret` | Webhook consumer |

Также поддерживаются `REDIS_URL`, `RABBITMQ_URL`, `RETRY_BASE_DELAY`,
`EXPIRY_INTERVAL`, `OUTBOX_POLL_INTERVAL`, `IDEMPOTENCY_CLEANUP_INTERVAL`,
`FAIL_FIRST_N`, `LOG_LEVEL`, `MIGRATE_ON_START`, `WORKER_METRICS_PORT`, `PORT`.

## API

Базовый URL: `http://localhost:8080`. `/v1/*` требуют `X-Api-Key`; `/healthz`,
`/readyz`, `/metrics` открыты. Ошибки — единый JSON (включая JSON 404/405):

```json
{"error":{"code":"insufficient_funds","message":"refund 7000 exceeds remaining 6000","request_id":"7f0c1d3e-..."}}
```

Коды: `validation_error` (400), `unauthorized` (401), `not_found` /
`account_not_found` / `payment_not_found` (404), `method_not_allowed` (405),
`invalid_state_transition` / `insufficient_funds` / `idempotency_in_progress` /
`idempotency_key_reused` (409), `idempotency_conflict` (422), `rate_limited`
(429), `not_ready` / `broker_unavailable` (503), `internal_error` (500).
`X-Request-Id` ≤128 печатных ASCII или UUID; тело JSON ≤1 MiB; неизвестные поля
запрещены.

| Метод и путь | Назначение |
|---|---|
| `GET /healthz`, `GET /readyz`, `GET /metrics` | Liveness, readiness (PostgreSQL), метрики |
| `POST /v1/accounts`, `GET /v1/accounts/{id}` | Счёт и баланс из ledger |
| `POST /v1/payments`, `GET /v1/payments/{id}` | Авторизация (нужен `Idempotency-Key`) и получение |
| `POST /v1/payments/{id}/capture`, `/cancel` | Полный capture / отмена (без тела и ключа) |
| `POST /v1/payments/{id}/refund` | Возврат (нужен `Idempotency-Key`) |
| `GET /v1/payments/{id}/ledger` | Journal'ы платежа |
| `GET /v1/ledger/trial-balance`, `/v1/ledger/accounts/{id}/entries` | Trial balance и проводки счёта |
| `POST /v1/reconciliations`, `GET /v1/reconciliations/{id}` | CSV-сверка и отчёт (`examples_limit` 1..50) |
| `GET /v1/dlq`, `POST /v1/dlq/{event_id}/redrive` | DLQ и повторная доставка |

Примеры:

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

Полный контракт: [`api/openapi.yaml`](api/openapi.yaml).

## Идемпотентность

- `Idempotency-Key` (1..255) обязателен для `POST /v1/payments` и
  `POST /v1/payments/{id}/refund`; scope — `METHOD + " " + path`.
- Хеш — SHA-256 канонического JSON (`UseNumber`, сортировка ключей, без пробелов).
- Вставка ключа, бизнес-операция и сохранение ответа (только 2xx) выполняются в
  одной транзакции; при ошибке ключ не сохраняется.
- Повтор с тем же телом возвращает сохранённые HTTP-код и точное тело и
  инкрементирует `idempotent_replays_total`; другой хеш → `422`.
- Пока операция `in_progress`, запрос опрашивает результат до 2 с, затем `409
  idempotency_in_progress`.
- Ключи живут `IDEMPOTENCY_TTL`; после истечения платёж создаётся заново
  (при занятом `provider_ref` — производный уникальный). Для возвратов ключ
  `(payment_id, idempotency_key)` уникален навсегда → `409
  idempotency_key_reused`.
- `provider_ref = "pay_" + hex(sha256("payment:" + idempotency_key))[:16]` (первое
  использование); `external_ref = "ref_" + hex(sha256("refund:" + provider_ref +
  ":" + refund_key))[:16]`.

## Платежи, возвраты, комиссия

- Суммы — `int64` в минорных единицах; валюты из `ALLOWED_CURRENCIES`.
- Статусы: `authorized`, `captured`, `partially_refunded`, `refunded`,
  `canceled`, `expired`, `failed`. Переходы: `authorized → captured | canceled |
  expired | failed`, `captured → partially_refunded | refunded`,
  `partially_refunded → partially_refunded | refunded`; иначе `409`.
- Partial capture не поддерживается. `capture`/`cancel` без тела и ключа;
  повтор → `409`. `authorized` старше `PAYMENT_TTL` → `expired` + событие.
- Комиссия: `fee = (amount * FEE_BPS + 5000) / 10000` (half-up, проверка
  переполнения), фиксируется при capture, при возврате не возвращается.
- Возврат: `{"amount_minor"?: int, "reason"?: string}`; без `amount_minor` —
  весь остаток; превышение → `409 insufficient_funds`; статус всегда `succeeded`.

## Ledger

- Счета создаются лениво: `provider_clearing`, `fee_revenue`,
  `merchant_payable:{account_id}`, `customer_receivable:{account_id}`; уникальны
  по `(code, currency)`.
- Capture: `Dr provider_clearing / Cr merchant_payable` на сумму и (если
  `fee > 0`) `Dr merchant_payable / Cr fee_revenue` на комиссию.
- Refund: `Dr merchant_payable / Cr provider_clearing`.
- Баланс: merchant `credit - debit`, customer `debit - credit`.
- `GET /v1/ledger/trial-balance` возвращает обороты по валютам и `balanced`;
  `GET /v1/ledger/accounts/{id}/entries` — проводки с `limit`/`offset`.

## Outbox, RabbitMQ, consumer, DLQ

- События `payment.captured`, `refund.created`, `payment.canceled`,
  `payment.expired` пишутся в `outbox` в одной транзакции с платежом/ledger.
- Relay: батч до 100 due-строк через `FOR UPDATE SKIP LOCKED`, публикация в
  `payments.events` (rk `webhook`) с publisher confirm, успех → `published_at`.
  Ошибка → `attempts`, `last_error`, backoff `base * 2^(attempts-1)` ±20%
  (до 5 мин); после `OUTBOX_MAX_ATTEMPTS` → `dead=true` и копия в `payments.dlq`.
- Топология: `payments.webhooks` (DLX `payments.dlx`), TTL retry-очереди
  `payments.retry.<delay>ms` (base × 2^k, k=0..4), `payments.dlq`.
- Consumer: prefetch=1, manual ack, проверка `processed_events`, POST на
  `WEBHOOK_URL` с `X-Event-Id`, `X-Event-Type`, `X-Event-Timestamp`,
  `X-Signature: sha256=<HMAC_SHA256(secret, timestamp + "." + body)>`.
  2xx → `processed_events` + ack; ошибка → retry с `x-attempt`; после лимита —
  `consumer_dlq` + `payments.dlq`.
- `GET /v1/dlq` объединяет dead outbox и `consumer_dlq`;
  `POST /v1/dlq/{event_id}/redrive` сбрасывает outbox или перепубликует
  consumer-событие (при недоступном RabbitMQ — `503` без удаления строки).
- API не зависит от RabbitMQ: события копятся в outbox; `/readyz` проверяет
  только PostgreSQL.

## Сверка

`POST /v1/reconciliations` — `multipart/form-data` с полем `file` и
опциональными `period_from`/`period_to` (`YYYY-MM-DD`, по умолчанию текущая
дата UTC). CSV: `external_ref,type,amount_minor,currency,occurred_at,status`
(`type ∈ payment|refund`, `status ∈ succeeded|failed`, RFC3339, сумма > 0).

Приоритет классификаций: `duplicate_in_statement` → `missing_in_internal` →
`status_mismatch` → `amount_mismatch` → `matched`; отдельно
`missing_in_provider` — settled-записи за период, отсутствующие в CSV.
Идемпотентность по SHA-256 файла: повтор даёт `200` с тем же `id`, новый файл —
`201`. Отчёт: `summary`, `items_total`, `examples` (`examples_limit` 1..50,
по умолчанию 5).

Fixture `testdata/statement.csv` (6 платежей + возврат): `matched=4`,
`duplicate=1`, `missing_in_internal=1`, `missing_in_provider=1`,
`amount_mismatch=1`, `status_mismatch=1`, `items_total=9`. В `make demo`
дополнительно платёж и возврат из шага 2–4 → `items_total=11`,
`missing_in_provider=3`.

## Метрики, health, логи

Метрики: `payments_total{status}`, `refunds_total`,
`idempotent_replays_total`, `outbox_attempts_total`,
`http_request_duration_seconds`, `outbox_lag_seconds`, `dlq_size`. API отдаёт
`/metrics` (lag/dlq через DB collector), worker — на `WORKER_METRICS_PORT`.
Логи — JSON `slog` с `request_id` и доменными id. `/readyz` при недоступности
PostgreSQL → `503 not_ready`. SIGTERM/SIGINT: API — до 10 с на in-flight
запросы, worker — общий дедлайн 10 с; проверка: `make check-shutdown`.

## Тесты и проверки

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

Покрытие `internal/domain` — 97.0% (порог ≥80%). Интеграционные тесты идут
на реальных PostgreSQL/RabbitMQ/Redis и покрывают все кейсы §12: жизненный
цикл, конкурентные возвраты и идемпотентность, ledger/trial balance, outbox и
откат, retry/DLQ/redrive, сверку, ошибки API, rate-limit, mock-webhook.

## Демо-сценарий

`make demo` пересоздаёт стек, ждёт health, проверяет идемпотентность и 50
параллельных запросов, capture 10000 + комиссия 300 + частичный возврат 4000 +
`409` на превышение, ledger/trial balance, сверку всех 6 классов, DLQ/redrive
без дублей и печатает метрики. Полный вывод — [`docs/demo.log`](docs/demo.log).

## Trade-offs

- **Outbox vs dual write:** запись события в БД и публикация в MQ неатомарны;
  outbox в одной транзакции с бизнес-данными даёт at-least-once доставку ценой
  задержки до `OUTBOX_POLL_INTERVAL` и требования идемпотентного consumer'а.
- **`FOR UPDATE SKIP LOCKED`:** несколько relay забирают разные пачки без
  блокировок; строгий порядок событий по агрегату не гарантируется.
- **At-least-once + идемпотентный consumer:** `processed_events` и дедупликация
  в mock-webhook исключают повторный эффект; retry через TTL-очереди, затем DLQ.
- **При 10k RPS:** API stateless за LB, партиционирование `outbox` и
  `journal_entries`, батчи/параллельные relay или Kafka, архивы ledger и
  снапшоты балансов, выделенные read-реплики/OLAP для отчётов и сверки,
  token bucket/Lua для rate-limit, несколько webhook-очередей.
- **Go vs Python:** выбран Go 1.23 — один статический бинарник на процесс,
  явные транзакции pgx, `net/http` без фреймворка, низкий overhead.

## Ограничения

- Аутентификация демо: общие `X-Api-Key` без RBAC/OAuth/TLS.
- Нет реального провайдера, partial capture и API-перехода в `failed`.
- Один webhook URL и consumer без per-merchant настроек.
- Rate-limit fixed-window в Redis, fail-open при недоступности Redis.
- Сверка только CSV вручную (API/CLI), файл ≤10 MiB.
- Базовые метрики без OpenTelemetry/Grafana/алертов.
- Docker Compose для локального запуска/демо, не для продакшена.

## Лицензия

MIT — [`LICENSE`](LICENSE).
