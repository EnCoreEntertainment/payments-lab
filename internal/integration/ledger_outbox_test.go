package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"payments-lab/internal/metrics"
	"payments-lab/internal/outbox"
	"payments-lab/internal/queue"
)

func TestLedgerInvariantsAccountEntriesAndImmutability(t *testing.T) {
	env := newEnv(t, envOptions{})
	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")
	paymentID := env.mustCreatePayment("pay-ledger-1", merchant, customer, 10000, "RUB")
	if resp := env.capture(paymentID); resp.Status != http.StatusOK {
		t.Fatalf("capture: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.refund(paymentID, "ledger-refund-1", i64(4000), "partial"); resp.Status != http.StatusCreated {
		t.Fatalf("refund: status=%d body=%s", resp.Status, resp.Body)
	}

	bal := env.request(http.MethodGet, "/v1/accounts/"+merchant, nil, nil)
	if bal.Status != http.StatusOK || bal.json(t)["balance_minor"].(float64) != 5700 {
		t.Fatalf("merchant balance: status=%d body=%s", bal.Status, bal.Body)
	}
	custBal := env.request(http.MethodGet, "/v1/accounts/"+customer, nil, nil)
	if custBal.Status != http.StatusOK || custBal.json(t)["balance_minor"].(float64) != 0 {
		t.Fatalf("customer balance: status=%d body=%s", custBal.Status, custBal.Body)
	}
	tb := env.request(http.MethodGet, "/v1/ledger/trial-balance", nil, nil)
	if tb.Status != http.StatusOK {
		t.Fatalf("trial balance: status=%d body=%s", tb.Status, tb.Body)
	}
	tbBody := tb.json(t)
	if tbBody["balanced"] != true || tbBody["difference_minor"].(float64) != 0 ||
		tbBody["total_debit_minor"].(float64) != tbBody["total_credit_minor"].(float64) {
		t.Fatalf("trial balance not balanced: %s", tb.Body)
	}
	currencies := tbBody["currencies"].([]any)
	if len(currencies) != 1 || currencies[0].(map[string]any)["currency"] != "RUB" {
		t.Fatalf("unexpected trial balance currencies: %s", tb.Body)
	}

	ctx := context.Background()
	var ledgerAccountID string
	if err := sharedPool.QueryRow(ctx,
		`SELECT id::text FROM ledger_accounts WHERE code = $1 AND currency::text = 'RUB'`,
		"merchant_payable:"+merchant).Scan(&ledgerAccountID); err != nil {
		t.Fatalf("find merchant ledger account: %v", err)
	}
	entries := env.request(http.MethodGet, "/v1/ledger/accounts/"+ledgerAccountID+"/entries?limit=2&offset=0", nil, nil)
	if entries.Status != http.StatusOK {
		t.Fatalf("account entries: status=%d body=%s", entries.Status, entries.Body)
	}
	entriesBody := entries.json(t)
	if entriesBody["total_debit_minor"].(float64) != 4300 || entriesBody["total_credit_minor"].(float64) != 10000 {
		t.Fatalf("unexpected account entry totals: %s", entries.Body)
	}
	if len(entriesBody["entries"].([]any)) != 2 || entriesBody["limit"].(float64) != 2 {
		t.Fatalf("unexpected account entries page: %s", entries.Body)
	}
	page2 := env.request(http.MethodGet, "/v1/ledger/accounts/"+ledgerAccountID+"/entries?limit=2&offset=2", nil, nil)
	if page2.Status != http.StatusOK || len(page2.json(t)["entries"].([]any)) != 1 {
		t.Fatalf("unexpected second page: status=%d body=%s", page2.Status, page2.Body)
	}
	if bad := env.request(http.MethodGet, "/v1/ledger/accounts/"+ledgerAccountID+"/entries?limit=0", nil, nil); bad.Status != http.StatusBadRequest || bad.errorCode(t) != "validation_error" {
		t.Fatalf("invalid limit: status=%d body=%s", bad.Status, bad.Body)
	}
	if missing := env.request(http.MethodGet, "/v1/ledger/accounts/"+uuid.NewString()+"/entries", nil, nil); missing.Status != http.StatusNotFound || missing.errorCode(t) != "not_found" {
		t.Fatalf("unknown ledger account: status=%d body=%s", missing.Status, missing.Body)
	}
	if nonUUID := env.request(http.MethodGet, "/v1/ledger/accounts/not-a-uuid/entries", nil, nil); nonUUID.Status != http.StatusNotFound || nonUUID.errorCode(t) != "not_found" {
		t.Fatalf("non-uuid ledger account: status=%d body=%s", nonUUID.Status, nonUUID.Body)
	}

	// Append-only: UPDATE and DELETE must fail with the trigger error.
	immutabilityQueries := []string{
		`UPDATE journal_entries SET amount_minor = amount_minor + 1 WHERE payment_id = $1::uuid`,
		`DELETE FROM journal_entries WHERE payment_id = $1::uuid`,
		`UPDATE journal_transactions SET kind = 'tampered' WHERE payment_id = $1::uuid`,
		`DELETE FROM journal_transactions WHERE payment_id = $1::uuid`,
	}
	for _, q := range immutabilityQueries {
		_, err := sharedPool.Exec(ctx, q, paymentID)
		if err == nil || !strings.Contains(err.Error(), "append-only") {
			t.Fatalf("expected append-only error for %q, got %v", q, err)
		}
	}

	// Deferred constraint trigger: an unbalanced journal cannot be committed.
	tx, err := sharedPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	accA, accB := uuid.NewString(), uuid.NewString()
	if _, err := tx.Exec(ctx, `INSERT INTO ledger_accounts (id, code, currency, type) VALUES ($1::uuid, $2, 'RUB', 'asset'), ($3::uuid, $4, 'RUB', 'liability')`,
		accA, "test_debit:"+accA, accB, "test_credit:"+accB); err != nil {
		t.Fatalf("insert test ledger accounts: %v", err)
	}
	journalID := uuid.NewString()
	if _, err := tx.Exec(ctx, `INSERT INTO journal_transactions (id, kind, idempotency_key) VALUES ($1::uuid, 'test', $2)`,
		journalID, "unbalanced:"+journalID); err != nil {
		t.Fatalf("insert test journal: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO journal_entries (journal_id, account_id, direction, amount_minor, currency) VALUES
		($1::uuid, $2::uuid, 'debit', 100, 'RUB'), ($1::uuid, $3::uuid, 'credit', 50, 'RUB')`,
		journalID, accA, accB); err != nil {
		t.Fatalf("insert unbalanced entries: %v", err)
	}
	if err := tx.Commit(ctx); err == nil || !strings.Contains(err.Error(), "unbalanced") {
		t.Fatalf("expected unbalanced journal commit error, got %v", err)
	}
	_ = tx.Rollback(ctx)
}

func TestOutboxPublishOnceConsumerDedupeAndWorkerMetrics(t *testing.T) {
	env := newEnv(t, envOptions{})
	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")
	paymentID := env.mustCreatePayment("pay-outbox-1", merchant, customer, 2500, "RUB")
	if resp := env.capture(paymentID); resp.Status != http.StatusOK {
		t.Fatalf("capture: status=%d body=%s", resp.Status, resp.Body)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM outbox WHERE event_type = 'payment.captured' AND aggregate_id = $1::uuid`, paymentID); n != 1 {
		t.Fatalf("expected 1 outbox event, got %d", n)
	}

	env.startConsumer()
	relay := env.newRelay(env.q)
	ctx := context.Background()
	result, err := relay.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("relay ProcessOnce: %v", err)
	}
	if result.Published != 1 || result.Selected != 1 {
		t.Fatalf("unexpected first relay result: %+v", result)
	}
	waitFor(t, 5*time.Second, "webhook delivery", func() bool {
		return env.mockSrv.Stats().DeliveriesCount == 1
	})
	if n := queryCount(t, `SELECT COUNT(*) FROM outbox WHERE published_at IS NOT NULL AND aggregate_id = $1::uuid`, paymentID); n != 1 {
		t.Fatalf("outbox row not marked published")
	}

	// Re-running the relay must not publish the same row again.
	second, err := relay.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("second relay ProcessOnce: %v", err)
	}
	if second.Selected != 0 || second.Published != 0 {
		t.Fatalf("expected no rows on second relay pass: %+v", second)
	}
	time.Sleep(150 * time.Millisecond)
	if got := env.mockSrv.Stats().DeliveriesCount; got != 1 {
		t.Fatalf("expected exactly 1 webhook delivery, got %d", got)
	}
	if got := env.queueDepth(queue.QueueWebhooks); got != 0 {
		t.Fatalf("expected empty webhook queue, depth=%d", got)
	}

	// Verify envelope shape and processed_events.
	var eventID, payload string
	if err := sharedPool.QueryRow(ctx,
		`SELECT event_id::text, payload::text FROM outbox WHERE aggregate_id = $1::uuid`, paymentID).Scan(&eventID, &payload); err != nil {
		t.Fatalf("read outbox payload: %v", err)
	}
	var envl struct {
		EventID       string         `json:"event_id"`
		EventType     string         `json:"event_type"`
		AggregateType string         `json:"aggregate_type"`
		AggregateID   string         `json:"aggregate_id"`
		OccurredAt    string         `json:"occurred_at"`
		Data          map[string]any `json:"data"`
	}
	if err := json.Unmarshal([]byte(payload), &envl); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	if envl.EventID != eventID || envl.EventType != "payment.captured" || envl.AggregateType != "payment" ||
		envl.AggregateID != paymentID || envl.OccurredAt == "" || envl.Data["payment_id"] != paymentID {
		t.Fatalf("unexpected envelope: %s", payload)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM processed_events WHERE event_id = $1::uuid AND consumer = 'webhook'`, eventID); n != 1 {
		t.Fatalf("expected processed_events row, got %d", n)
	}

	// Duplicate redelivery must be skipped via processed_events.
	if err := env.q.Publish(ctx, []byte(payload), amqp.Table{"x-event-id": eventID, "x-event-type": envl.EventType}); err != nil {
		t.Fatalf("publish duplicate: %v", err)
	}
	waitFor(t, 3*time.Second, "duplicate delivery consumed", func() bool {
		return env.queueDepth(queue.QueueWebhooks) == 0
	})
	time.Sleep(200 * time.Millisecond)
	stats := env.mockSrv.Stats()
	if stats.DeliveriesCount != 1 || stats.UniqueEffects != 1 || stats.Effects[eventID] != 1 {
		t.Fatalf("duplicate delivery caused duplicate webhook: %+v", stats)
	}

	// Worker metrics include real outbox gauges.
	wm := metrics.NewWorker()
	wrelay := outbox.NewRelay(env.st, env.q, outbox.RelayConfig{
		PollInterval: 20 * time.Millisecond, BatchSize: 100, MaxAttempts: 5,
	}, env.logger, wm)
	wrelay.RefreshMetrics(ctx)
	rec := httptest.NewRecorder()
	wm.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	text := rec.Body.String()
	for _, want := range []string{"outbox_lag_seconds ", "dlq_size 0", "outbox_attempts_total"} {
		if !strings.Contains(text, want) {
			t.Fatalf("worker metrics missing %q:\n%s", want, text)
		}
	}
}

func TestOutboxRetryBackoffDeadAndRedrive(t *testing.T) {
	env := newEnv(t, envOptions{})
	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")
	paymentID := env.mustCreatePayment("pay-outbox-retry-1", merchant, customer, 3000, "RUB")
	if resp := env.capture(paymentID); resp.Status != http.StatusOK {
		t.Fatalf("capture: status=%d body=%s", resp.Status, resp.Body)
	}
	ctx := context.Background()
	var eventID string
	if err := sharedPool.QueryRow(ctx, `SELECT event_id::text FROM outbox WHERE aggregate_id = $1::uuid`, paymentID).Scan(&eventID); err != nil {
		t.Fatalf("select outbox event: %v", err)
	}

	fake := &fakePublisher{fail: true}
	relay := env.newRelay(fake)

	// Attempts 1..4 schedule exponential backoff with ±20% jitter; attempt 5
	// marks the event dead and copies it best-effort to payments.dlq.
	for attempt := 1; attempt <= 4; attempt++ {
		if _, err := sharedPool.Exec(ctx, `UPDATE outbox SET next_attempt_at = now() WHERE event_id = $1::uuid`, eventID); err != nil {
			t.Fatalf("make outbox due: %v", err)
		}
		res, err := relay.ProcessOnce(ctx)
		if err != nil {
			t.Fatalf("relay attempt %d: %v", attempt, err)
		}
		if res.Failed != 1 || res.Published != 0 || len(res.Dead) != 0 {
			t.Fatalf("attempt %d unexpected result: %+v", attempt, res)
		}
		var attempts int
		var dead bool
		var seconds float64
		if err := sharedPool.QueryRow(ctx, `
			SELECT attempts, dead, EXTRACT(EPOCH FROM next_attempt_at - now())::float8
			FROM outbox WHERE event_id = $1::uuid
		`, eventID).Scan(&attempts, &dead, &seconds); err != nil {
			t.Fatalf("read outbox state: %v", err)
		}
		if attempts != attempt || dead {
			t.Fatalf("attempt %d: attempts=%d dead=%v", attempt, attempts, dead)
		}
		base := float64(int64(1) << (attempt - 1))
		if seconds < base*0.7 || seconds > base*1.35 {
			t.Fatalf("attempt %d: next attempt in %.2fs outside backoff range for base %.0fs", attempt, seconds, base)
		}
	}

	if _, err := sharedPool.Exec(ctx, `UPDATE outbox SET next_attempt_at = now() WHERE event_id = $1::uuid`, eventID); err != nil {
		t.Fatalf("make outbox due: %v", err)
	}
	res, err := relay.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("relay attempt 5: %v", err)
	}
	if res.Failed != 1 || res.Published != 0 || len(res.Dead) != 1 || res.Dead[0].EventID != eventID {
		t.Fatalf("attempt 5 should dead-letter event: %+v", res)
	}
	var attempts int
	var dead, published bool
	var lastError string
	if err := sharedPool.QueryRow(ctx, `
		SELECT attempts, dead, published_at IS NOT NULL, COALESCE(last_error, '')
		FROM outbox WHERE event_id = $1::uuid
	`, eventID).Scan(&attempts, &dead, &published, &lastError); err != nil {
		t.Fatalf("read dead outbox row: %v", err)
	}
	if attempts != 5 || !dead || published || !strings.Contains(lastError, "simulated publisher failure") {
		t.Fatalf("unexpected dead row: attempts=%d dead=%v published=%v last_error=%q", attempts, dead, published, lastError)
	}
	pubCalls, dlqCalls := fake.counts()
	if pubCalls != 5 || dlqCalls != 1 || len(fake.dlq) != 1 {
		t.Fatalf("expected 5 publish calls and 1 DLQ copy, got %d/%d (dlq bodies=%d)", pubCalls, dlqCalls, len(fake.dlq))
	}
	metricsResp := env.request(http.MethodGet, "/metrics", nil, nil)
	if !strings.Contains(string(metricsResp.Body), "outbox_attempts_total 5") {
		t.Fatalf("expected outbox_attempts_total 5, metrics:\n%s", metricsResp.Body)
	}

	// DLQ listing shows the dead event; public API requires auth.
	if unauth := env.request(http.MethodGet, "/v1/dlq", map[string]string{"X-Api-Key": "wrong"}, nil); unauth.Status != http.StatusUnauthorized {
		t.Fatalf("unauthorized DLQ list: status=%d", unauth.Status)
	}
	dlq := env.request(http.MethodGet, "/v1/dlq?limit=10&offset=0", nil, nil)
	if dlq.Status != http.StatusOK {
		t.Fatalf("list DLQ: status=%d body=%s", dlq.Status, dlq.Body)
	}
	dlqBody := dlq.json(t)
	if dlqBody["total"].(float64) != 1 {
		t.Fatalf("expected DLQ total 1: %s", dlq.Body)
	}
	items := dlqBody["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("expected 1 DLQ item: %s", dlq.Body)
	}
	item := items[0].(map[string]any)
	if item["event_id"] != eventID || item["source"] != "outbox" || item["event_type"] != "payment.captured" {
		t.Fatalf("unexpected DLQ item: %s", dlq.Body)
	}
	if bad := env.request(http.MethodGet, "/v1/dlq?limit=0", nil, nil); bad.Status != http.StatusBadRequest || bad.errorCode(t) != "validation_error" {
		t.Fatalf("invalid DLQ limit: status=%d body=%s", bad.Status, bad.Body)
	}

	// Redrive via API resets the row; the real relay then publishes it once.
	env.startConsumer()
	redrive := env.request(http.MethodPost, "/v1/dlq/"+eventID+"/redrive", nil, nil)
	if redrive.Status != http.StatusOK {
		t.Fatalf("redrive: status=%d body=%s", redrive.Status, redrive.Body)
	}
	if redrive.json(t)["source"] != "outbox" || redrive.json(t)["status"] != "requeued" {
		t.Fatalf("unexpected redrive body: %s", redrive.Body)
	}
	var redriveAttempts int
	var redriveDead bool
	var redriveErr *string
	if err := sharedPool.QueryRow(ctx, `
		SELECT attempts, dead, last_error FROM outbox WHERE event_id = $1::uuid
	`, eventID).Scan(&redriveAttempts, &redriveDead, &redriveErr); err != nil {
		t.Fatalf("read redriven row: %v", err)
	}
	if redriveAttempts != 0 || redriveDead || redriveErr != nil {
		t.Fatalf("redrive did not reset row: attempts=%d dead=%v last_error=%v", redriveAttempts, redriveDead, redriveErr)
	}
	if again := env.request(http.MethodPost, "/v1/dlq/"+eventID+"/redrive", nil, nil); again.Status != http.StatusNotFound || again.errorCode(t) != "not_found" {
		t.Fatalf("second redrive: status=%d body=%s", again.Status, again.Body)
	}
	if missing := env.request(http.MethodPost, "/v1/dlq/"+uuid.NewString()+"/redrive", nil, nil); missing.Status != http.StatusNotFound || missing.errorCode(t) != "not_found" {
		t.Fatalf("unknown redrive: status=%d body=%s", missing.Status, missing.Body)
	}

	realRelay := env.newRelay(env.q)
	pubResult, err := realRelay.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("real relay after redrive: %v", err)
	}
	if pubResult.Published != 1 {
		t.Fatalf("expected redriven event to be published, result=%+v", pubResult)
	}
	waitFor(t, 5*time.Second, "redriven webhook delivery", func() bool {
		return env.mockSrv.Stats().DeliveriesCount == 1
	})
	if n := queryCount(t, `SELECT COUNT(*) FROM processed_events WHERE event_id = $1::uuid`, eventID); n != 1 {
		t.Fatalf("expected processed event after redrive, got %d", n)
	}
	dlqAfter := env.request(http.MethodGet, "/v1/dlq", nil, nil)
	if dlqAfter.Status != http.StatusOK || dlqAfter.json(t)["total"].(float64) != 0 {
		t.Fatalf("expected empty DLQ after redrive: %s", dlqAfter.Body)
	}
}

func TestConsumerRetryDLQRedriveAndBrokerUnavailable(t *testing.T) {
	env := newEnv(t, envOptions{failFirstN: 5})
	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")
	paymentID := env.mustCreatePayment("pay-consumer-dlq-1", merchant, customer, 1800, "RUB")
	if resp := env.capture(paymentID); resp.Status != http.StatusOK {
		t.Fatalf("capture: status=%d body=%s", resp.Status, resp.Body)
	}
	ctx := context.Background()
	var eventID string
	if err := sharedPool.QueryRow(ctx, `SELECT event_id::text FROM outbox WHERE aggregate_id = $1::uuid`, paymentID).Scan(&eventID); err != nil {
		t.Fatalf("select outbox event: %v", err)
	}

	env.startConsumer()
	relay := env.newRelay(env.q)
	if _, err := relay.ProcessOnce(ctx); err != nil {
		t.Fatalf("relay ProcessOnce: %v", err)
	}

	// FAIL_FIRST_N=5 with CONSUMER_MAX_ATTEMPTS=5: attempts 1..4 go to retry
	// queues (20/40/80/160ms), attempt 5 records consumer_dlq and ack.
	waitFor(t, 8*time.Second, "consumer DLQ record", func() bool {
		return queryCount(t, `SELECT COUNT(*) FROM consumer_dlq WHERE event_id = $1::uuid`, eventID) == 1 &&
			env.mockSrv.Stats().FailedCount == 5
	})
	var consumer, eventType string
	var dbAttempts int
	var lastError string
	if err := sharedPool.QueryRow(ctx, `
		SELECT consumer, event_type, attempts, COALESCE(last_error, '')
		FROM consumer_dlq WHERE event_id = $1::uuid
	`, eventID).Scan(&consumer, &eventType, &dbAttempts, &lastError); err != nil {
		t.Fatalf("read consumer_dlq: %v", err)
	}
	if consumer != "webhook" || eventType != "payment.captured" || dbAttempts != 5 || !strings.Contains(lastError, "HTTP 500") {
		t.Fatalf("unexpected consumer_dlq row: consumer=%q type=%q attempts=%d err=%q", consumer, eventType, dbAttempts, lastError)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM processed_events WHERE event_id = $1::uuid`, eventID); n != 0 {
		t.Fatalf("failed event must not be marked processed, got %d", n)
	}
	waitFor(t, 3*time.Second, "DLQ copy in RabbitMQ", func() bool {
		return env.queueDepth(queue.QueueDLQ) >= 1
	})
	if got := env.queueDepth(queue.QueueWebhooks); got != 0 {
		t.Fatalf("expected empty webhook queue, depth=%d", got)
	}

	dlq := env.request(http.MethodGet, "/v1/dlq?limit=1&offset=0", nil, nil)
	if dlq.Status != http.StatusOK {
		t.Fatalf("list DLQ: status=%d body=%s", dlq.Status, dlq.Body)
	}
	dlqBody := dlq.json(t)
	if dlqBody["total"].(float64) != 1 {
		t.Fatalf("expected total 1: %s", dlq.Body)
	}
	item := dlqBody["items"].([]any)[0].(map[string]any)
	if item["source"] != "consumer" || item["event_id"] != eventID || item["attempts"].(float64) != 5 {
		t.Fatalf("unexpected consumer DLQ item: %s", dlq.Body)
	}
	emptyPage := env.request(http.MethodGet, "/v1/dlq?limit=10&offset=5", nil, nil)
	if emptyPage.Status != http.StatusOK || len(emptyPage.json(t)["items"].([]any)) != 0 || emptyPage.json(t)["total"].(float64) != 1 {
		t.Fatalf("unexpected paged DLQ: %s", emptyPage.Body)
	}

	// Reset mock-webhook failures and redrive the consumer DLQ event.
	resetReq, _ := http.NewRequest(http.MethodPost, env.mockHTTP.URL+"/_admin/reset", bytes.NewReader([]byte(`{"fail_first_n":0}`)))
	resetReq.Header.Set("Content-Type", "application/json")
	resetResp, err := http.DefaultClient.Do(resetReq)
	if err != nil {
		t.Fatalf("mock reset: %v", err)
	}
	_, _ = io.Copy(io.Discard, resetResp.Body)
	resetResp.Body.Close()
	if resetResp.StatusCode != http.StatusOK {
		t.Fatalf("mock reset status=%d", resetResp.StatusCode)
	}

	redrive := env.request(http.MethodPost, "/v1/dlq/"+eventID+"/redrive", nil, nil)
	if redrive.Status != http.StatusOK || redrive.json(t)["source"] != "consumer" {
		t.Fatalf("consumer redrive: status=%d body=%s", redrive.Status, redrive.Body)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM consumer_dlq WHERE event_id = $1::uuid`, eventID); n != 0 {
		t.Fatalf("expected consumer_dlq row deleted, got %d", n)
	}
	waitFor(t, 5*time.Second, "redriven webhook delivery", func() bool {
		return env.mockSrv.Stats().DeliveriesCount == 1
	})
	if n := queryCount(t, `SELECT COUNT(*) FROM processed_events WHERE event_id = $1::uuid AND consumer = 'webhook'`, eventID); n != 1 {
		t.Fatalf("expected processed row after redrive, got %d", n)
	}
	stats := env.mockSrv.Stats()
	if stats.UniqueEffects != 1 || stats.Effects[eventID] != 1 {
		t.Fatalf("expected single effect after redrive: %+v", stats)
	}
	if again := env.request(http.MethodPost, "/v1/dlq/"+eventID+"/redrive", nil, nil); again.Status != http.StatusNotFound || again.errorCode(t) != "not_found" {
		t.Fatalf("redrive after success: status=%d body=%s", again.Status, again.Body)
	}

	// Duplicate redelivery after success is skipped by processed_events.
	var payload string
	if err := sharedPool.QueryRow(ctx, `SELECT payload::text FROM outbox WHERE event_id = $1::uuid`, eventID).Scan(&payload); err != nil {
		t.Fatalf("read payload: %v", err)
	}
	if err := env.q.Publish(ctx, []byte(payload), amqp.Table{"x-event-id": eventID, "x-event-type": "payment.captured"}); err != nil {
		t.Fatalf("publish duplicate: %v", err)
	}
	waitFor(t, 3*time.Second, "duplicate consumed", func() bool { return env.queueDepth(queue.QueueWebhooks) == 0 })
	time.Sleep(200 * time.Millisecond)
	if got := env.mockSrv.Stats().DeliveriesCount; got != 1 {
		t.Fatalf("duplicate redelivery invoked webhook twice: deliveries=%d", got)
	}

	// F-11: API accepts payments while its broker client is unreachable, and
	// consumer DLQ redrive returns 503 broker_unavailable keeping the row.
	brokenQueue := queue.New("amqp://payments:payments@127.0.0.1:1/", env.cfg.RetryDelays(), env.logger)
	t.Cleanup(func() { _ = brokenQueue.Close() })
	brokenAPI := env.newAPIServerWithQueue(brokenQueue, nil)
	brokenReq := func(method, path string, headers map[string]string, body []byte) apiResponse {
		req, err := http.NewRequest(method, brokenAPI.URL+path, bytes.NewReader(body))
		if err != nil {
			t.Fatalf("build broken request: %v", err)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("X-Api-Key", env.apiKey)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("broken API request: %v", err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return apiResponse{Status: resp.StatusCode, Body: b, Header: resp.Header.Clone()}
	}

	ready := brokenReq(http.MethodGet, "/readyz", nil, nil)
	if ready.Status != http.StatusOK {
		t.Fatalf("readyz must not depend on RabbitMQ: status=%d body=%s", ready.Status, ready.Body)
	}
	payBody := []byte(fmt.Sprintf(
		`{"merchant_id":"%s","customer_id":"%s","amount_minor":800,"currency":"RUB"}`,
		merchant, customer))
	create := brokenReq(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": "offline-broker-pay"}, payBody)
	if create.Status != http.StatusCreated {
		t.Fatalf("payment must be accepted while broker is unreachable: status=%d body=%s", create.Status, create.Body)
	}
	offlineID := create.paymentID(t)
	capOffline := brokenReq(http.MethodPost, "/v1/payments/"+offlineID+"/capture", nil, nil)
	if capOffline.Status != http.StatusOK {
		t.Fatalf("capture must be accepted while broker is unreachable: status=%d body=%s", capOffline.Status, capOffline.Body)
	}

	// Later the real relay publishes pending outbox rows and webhook gets them.
	if _, err := relay.ProcessOnce(ctx); err != nil {
		t.Fatalf("real relay for offline payment: %v", err)
	}
	waitFor(t, 5*time.Second, "offline payment webhook", func() bool {
		return env.mockSrv.Stats().DeliveriesCount == 2
	})

	// Consumer DLQ redrive with unreachable broker → 503 and row stays.
	dlqEventID := uuid.NewString()
	if err := env.st.RecordConsumerDLQ(ctx, dlqEventID, "webhook", "payment.captured", &offlineID,
		[]byte(`{"event_id":"`+dlqEventID+`","event_type":"payment.captured","aggregate_type":"payment","aggregate_id":"`+offlineID+`","data":{}}`), 5, "boom"); err != nil {
		t.Fatalf("record consumer dlq: %v", err)
	}
	failRedrive := brokenReq(http.MethodPost, "/v1/dlq/"+dlqEventID+"/redrive", nil, nil)
	if failRedrive.Status != http.StatusServiceUnavailable || failRedrive.errorCode(t) != "broker_unavailable" {
		t.Fatalf("redrive with broker down: status=%d body=%s", failRedrive.Status, failRedrive.Body)
	}
	if _, err := env.st.GetConsumerDLQ(ctx, dlqEventID); err != nil {
		t.Fatalf("consumer_dlq row must remain after failed redrive: %v", err)
	}
}

func TestOutboxInsertFailureRollsBackBusinessTransaction(t *testing.T) {
	env := newEnv(t, envOptions{})
	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")
	paymentID := env.mustCreatePayment("pay-rollback-1", merchant, customer, 4200, "RUB")
	ctx := context.Background()

	if _, err := sharedPool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION test_fail_outbox_insert() RETURNS trigger
		LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced outbox failure'; END $$;
		CREATE TRIGGER test_fail_outbox_trigger
		BEFORE INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION test_fail_outbox_insert();
	`); err != nil {
		t.Fatalf("install failing outbox trigger: %v", err)
	}
	t.Cleanup(func() {
		_, _ = sharedPool.Exec(context.Background(), `
			DROP TRIGGER IF EXISTS test_fail_outbox_trigger ON outbox;
			DROP FUNCTION IF EXISTS test_fail_outbox_insert();
		`)
	})

	resp := env.capture(paymentID)
	if resp.Status != http.StatusInternalServerError || resp.errorCode(t) != "internal_error" {
		t.Fatalf("expected internal_error when outbox insert fails: status=%d body=%s", resp.Status, resp.Body)
	}
	pay := env.getPayment(paymentID).json(t)
	if pay["status"] != "authorized" || pay["captured_minor"].(float64) != 0 || pay["fee_minor"].(float64) != 0 {
		t.Fatalf("payment must roll back to authorized: %s", env.getPayment(paymentID).Body)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM journal_transactions WHERE payment_id = $1::uuid`, paymentID); n != 0 {
		t.Fatalf("expected 0 journals after rollback, got %d", n)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM journal_entries WHERE payment_id = $1::uuid`, paymentID); n != 0 {
		t.Fatalf("expected 0 journal entries after rollback, got %d", n)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM outbox WHERE aggregate_id = $1::uuid`, paymentID); n != 0 {
		t.Fatalf("expected 0 outbox rows after rollback, got %d", n)
	}

	if _, err := sharedPool.Exec(ctx, `DROP TRIGGER test_fail_outbox_trigger ON outbox`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}
	okResp := env.capture(paymentID)
	if okResp.Status != http.StatusOK {
		t.Fatalf("capture after trigger removal: status=%d body=%s", okResp.Status, okResp.Body)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM outbox WHERE aggregate_id = $1::uuid`, paymentID); n != 1 {
		t.Fatalf("expected 1 outbox row after successful capture, got %d", n)
	}
}
