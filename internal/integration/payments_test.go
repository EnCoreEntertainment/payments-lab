package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"payments-lab/internal/domain"
)

func TestPaymentLifecycleAndFullRefund(t *testing.T) {
	env := newEnv(t, envOptions{})
	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")

	resp := env.createPayment("pay-lifecycle-1", merchant, customer, 5000, "RUB")
	if resp.Status != http.StatusCreated {
		t.Fatalf("create payment: status=%d body=%s", resp.Status, resp.Body)
	}
	created := resp.json(t)
	paymentID, _ := created["id"].(string)
	if created["status"] != "authorized" {
		t.Fatalf("expected authorized, got %v", created["status"])
	}
	providerRef, _ := created["provider_ref"].(string)
	if providerRef != domain.ProviderRefForKey("pay-lifecycle-1") {
		t.Fatalf("unexpected provider_ref %q", providerRef)
	}
	if created["captured_minor"].(float64) != 0 || created["refunded_minor"].(float64) != 0 || created["fee_minor"].(float64) != 0 {
		t.Fatalf("unexpected initial amounts: %s", resp.Body)
	}

	capResp := env.capture(paymentID)
	if capResp.Status != http.StatusOK {
		t.Fatalf("capture: status=%d body=%s", capResp.Status, capResp.Body)
	}
	captured := capResp.json(t)
	if captured["status"] != "captured" || captured["captured_minor"].(float64) != 5000 || captured["fee_minor"].(float64) != 150 {
		t.Fatalf("unexpected capture result: %s", capResp.Body)
	}
	if resp := env.capture(paymentID); resp.Status != http.StatusConflict || resp.errorCode(t) != "invalid_state_transition" {
		t.Fatalf("second capture: status=%d body=%s", resp.Status, resp.Body)
	}

	bal := env.request(http.MethodGet, "/v1/accounts/"+merchant, nil, nil)
	if bal.Status != http.StatusOK || bal.json(t)["balance_minor"].(float64) != 4850 {
		t.Fatalf("merchant balance after capture: status=%d body=%s", bal.Status, bal.Body)
	}

	refundResp := env.requestJSON(http.MethodPost, "/v1/payments/"+paymentID+"/refund",
		map[string]string{"Idempotency-Key": "refund-life-1"}, map[string]any{})
	if refundResp.Status != http.StatusCreated {
		t.Fatalf("full refund: status=%d body=%s", refundResp.Status, refundResp.Body)
	}
	refundBody := refundResp.json(t)
	payObj := refundBody["payment"].(map[string]any)
	refObj := refundBody["refund"].(map[string]any)
	if payObj["status"] != "refunded" || payObj["refunded_minor"].(float64) != 5000 {
		t.Fatalf("unexpected payment after full refund: %s", refundResp.Body)
	}
	if refObj["amount_minor"].(float64) != 5000 || refObj["status"] != "succeeded" {
		t.Fatalf("unexpected refund: %s", refundResp.Body)
	}
	if refObj["external_ref"] != domain.RefundExternalRef(providerRef, "refund-life-1") {
		t.Fatalf("unexpected refund external_ref: %v", refObj["external_ref"])
	}

	repeat := env.refund(paymentID, "refund-life-2", nil, "")
	if repeat.Status != http.StatusConflict || repeat.errorCode(t) != "invalid_state_transition" {
		t.Fatalf("refund after full refund: status=%d body=%s", repeat.Status, repeat.Body)
	}

	bal = env.request(http.MethodGet, "/v1/accounts/"+merchant, nil, nil)
	if bal.Status != http.StatusOK || bal.json(t)["balance_minor"].(float64) != -150 {
		t.Fatalf("merchant balance after full refund (fee not refunded): status=%d body=%s", bal.Status, bal.Body)
	}
	custBal := env.request(http.MethodGet, "/v1/accounts/"+customer, nil, nil)
	if custBal.Status != http.StatusOK || custBal.json(t)["balance_minor"].(float64) != 0 {
		t.Fatalf("customer balance: status=%d body=%s", custBal.Status, custBal.Body)
	}

	ledgerResp := env.request(http.MethodGet, "/v1/payments/"+paymentID+"/ledger", nil, nil)
	if ledgerResp.Status != http.StatusOK {
		t.Fatalf("payment ledger: status=%d body=%s", ledgerResp.Status, ledgerResp.Body)
	}
	journals := ledgerResp.json(t)["journals"].([]any)
	if len(journals) != 2 {
		t.Fatalf("expected 2 journals (capture+refund), got %d: %s", len(journals), ledgerResp.Body)
	}
	captureJournal := journals[0].(map[string]any)
	refundJournal := journals[1].(map[string]any)
	if len(captureJournal["entries"].([]any)) != 4 || len(refundJournal["entries"].([]any)) != 2 {
		t.Fatalf("unexpected journal entries: %s", ledgerResp.Body)
	}

	tb := env.request(http.MethodGet, "/v1/ledger/trial-balance", nil, nil)
	if tb.Status != http.StatusOK {
		t.Fatalf("trial balance: status=%d body=%s", tb.Status, tb.Body)
	}
	tbBody := tb.json(t)
	if tbBody["balanced"] != true || tbBody["difference_minor"].(float64) != 0 {
		t.Fatalf("trial balance not balanced: %s", tb.Body)
	}
}

func TestPartialRefundsThreeThen409(t *testing.T) {
	env := newEnv(t, envOptions{})
	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")
	paymentID := env.mustCreatePayment("pay-partial-1", merchant, customer, 1000, "RUB")
	if resp := env.capture(paymentID); resp.Status != http.StatusOK {
		t.Fatalf("capture: status=%d body=%s", resp.Status, resp.Body)
	}

	wantStatuses := []string{"partially_refunded", "partially_refunded", "refunded"}
	for i := 0; i < 3; i++ {
		resp := env.refund(paymentID, fmt.Sprintf("partial-key-%d", i), i64(300), "partial")
		if i < 2 {
			if resp.Status != http.StatusCreated {
				t.Fatalf("refund %d: status=%d body=%s", i, resp.Status, resp.Body)
			}
			payObj := resp.json(t)["payment"].(map[string]any)
			if payObj["status"] != wantStatuses[i] || payObj["refunded_minor"].(float64) != float64(300*(i+1)) {
				t.Fatalf("refund %d unexpected payment: %s", i, resp.Body)
			}
		} else {
			// 3 x 300 = 900 < 1000, so the third refund leaves partially_refunded.
			if resp.Status != http.StatusCreated {
				t.Fatalf("refund %d: status=%d body=%s", i, resp.Status, resp.Body)
			}
			payObj := resp.json(t)["payment"].(map[string]any)
			if payObj["status"] != "partially_refunded" || payObj["refunded_minor"].(float64) != 900 {
				t.Fatalf("refund %d unexpected payment: %s", i, resp.Body)
			}
		}
	}

	fourth := env.refund(paymentID, "partial-key-4", i64(300), "too much")
	if fourth.Status != http.StatusConflict || fourth.errorCode(t) != "insufficient_funds" {
		t.Fatalf("fourth refund: status=%d body=%s", fourth.Status, fourth.Body)
	}
	remaining := env.refund(paymentID, "partial-key-5", nil, "remaining")
	if remaining.Status != http.StatusCreated {
		t.Fatalf("remaining refund: status=%d body=%s", remaining.Status, remaining.Body)
	}
	if remaining.json(t)["payment"].(map[string]any)["status"] != "refunded" {
		t.Fatalf("expected refunded after remaining refund: %s", remaining.Body)
	}
}

func rawRefund(baseURL, apiKey, paymentID, key string, amount int64) (int, []byte, error) {
	payload, _ := json.Marshal(map[string]any{"amount_minor": amount})
	url := baseURL + "/v1/payments/" + paymentID + "/refund"
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", apiKey)
	req.Header.Set("Idempotency-Key", key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, buf.Bytes(), nil
}

func TestConcurrentRefunds20x300Of1000(t *testing.T) {
	env := newEnv(t, envOptions{})
	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")
	paymentID := env.mustCreatePayment("pay-concurrent-refunds", merchant, customer, 1000, "RUB")
	if resp := env.capture(paymentID); resp.Status != http.StatusOK {
		t.Fatalf("capture: status=%d body=%s", resp.Status, resp.Body)
	}

	const workers = 20
	type result struct {
		status int
		body   []byte
		err    error
	}
	results := make([]result, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			status, body, err := rawRefund(env.apiHTTP.URL, env.apiKey, paymentID, fmt.Sprintf("conc-refund-%d", i), 300)
			results[i] = result{status: status, body: body, err: err}
		}(i)
	}
	close(start)
	wg.Wait()

	success, conflict := 0, 0
	for i, r := range results {
		if r.err != nil {
			t.Fatalf("worker %d transport error: %v", i, r.err)
		}
		switch r.status {
		case http.StatusCreated:
			success++
		case http.StatusConflict:
			conflict++
			var envBody struct {
				Error struct {
					Code string `json:"code"`
				} `json:"error"`
			}
			if err := json.Unmarshal(r.body, &envBody); err != nil || envBody.Error.Code != "insufficient_funds" {
				t.Fatalf("worker %d conflict body: %s (err=%v)", i, r.body, err)
			}
		default:
			t.Fatalf("worker %d unexpected status %d body=%s", i, r.status, r.body)
		}
	}
	if success != 3 || conflict != workers-3 {
		t.Fatalf("expected 3 successes and %d conflicts, got %d/%d", workers-3, success, conflict)
	}

	payResp := env.getPayment(paymentID)
	pay := payResp.json(t)
	if pay["status"] != "partially_refunded" || pay["refunded_minor"].(float64) != 900 {
		t.Fatalf("unexpected payment after concurrent refunds: %s", payResp.Body)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM refunds WHERE payment_id = $1::uuid`, paymentID); n != 3 {
		t.Fatalf("expected 3 refund rows, got %d", n)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM journal_transactions WHERE payment_id = $1::uuid AND kind = 'refund'`, paymentID); n != 3 {
		t.Fatalf("expected 3 refund journals, got %d", n)
	}
	tb := env.request(http.MethodGet, "/v1/ledger/trial-balance", nil, nil)
	if tb.Status != http.StatusOK || tb.json(t)["balanced"] != true {
		t.Fatalf("trial balance: status=%d body=%s", tb.Status, tb.Body)
	}
}

func TestIdempotencyReplayConflictAndRollback(t *testing.T) {
	env := newEnv(t, envOptions{})
	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")

	body1 := []byte(fmt.Sprintf(
		`{ "currency": "RUB", "amount_minor": 7000, "merchant_id": "%s", "customer_id": "%s", "description": "idem", "metadata": {"b": 2, "a": 1} }`,
		merchant, customer))
	body2 := []byte(fmt.Sprintf(
		`{"metadata":{"a":1,"b":2},"description":"idem","customer_id":"%s","merchant_id":"%s","amount_minor":7000,"currency":"RUB"}`,
		customer, merchant))
	headers := map[string]string{"Idempotency-Key": "idem-key-1"}

	first := env.request(http.MethodPost, "/v1/payments", headers, body1)
	second := env.request(http.MethodPost, "/v1/payments", headers, body2)
	if first.Status != http.StatusCreated || second.Status != http.StatusCreated {
		t.Fatalf("idempotent requests: first=%d %s second=%d %s", first.Status, first.Body, second.Status, second.Body)
	}
	if !bytes.Equal(first.Body, second.Body) {
		t.Fatalf("idempotent replay body differs:\nfirst:  %s\nsecond: %s", first.Body, second.Body)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM payments`); n != 1 {
		t.Fatalf("expected 1 payment, got %d", n)
	}
	metricsResp := env.request(http.MethodGet, "/metrics", map[string]string{"X-Api-Key": ""}, nil)
	if !strings.Contains(string(metricsResp.Body), "idempotent_replays_total 1") {
		t.Fatalf("expected idempotent_replays_total 1, metrics:\n%s", metricsResp.Body)
	}

	conflictBody := []byte(fmt.Sprintf(
		`{"merchant_id":"%s","customer_id":"%s","amount_minor":7001,"currency":"RUB"}`,
		merchant, customer))
	conflict := env.request(http.MethodPost, "/v1/payments", headers, conflictBody)
	if conflict.Status != http.StatusUnprocessableEntity || conflict.errorCode(t) != "idempotency_conflict" {
		t.Fatalf("conflicting request: status=%d body=%s", conflict.Status, conflict.Body)
	}

	// Failed operations must roll back the idempotency key so that the key can
	// be used again (even with a different body).
	missingCustomer := "00000000-0000-4000-8000-000000000001"
	failHeaders := map[string]string{"Idempotency-Key": "idem-key-error"}
	failBody := []byte(fmt.Sprintf(
		`{"merchant_id":"%s","customer_id":"%s","amount_minor":1000,"currency":"RUB"}`,
		merchant, missingCustomer))
	failResp := env.request(http.MethodPost, "/v1/payments", failHeaders, failBody)
	if failResp.Status != http.StatusNotFound || failResp.errorCode(t) != "account_not_found" {
		t.Fatalf("expected account_not_found, got status=%d body=%s", failResp.Status, failResp.Body)
	}
	fixedBody := []byte(fmt.Sprintf(
		`{"merchant_id":"%s","customer_id":"%s","amount_minor":1000,"currency":"RUB"}`,
		merchant, customer))
	retryResp := env.request(http.MethodPost, "/v1/payments", failHeaders, fixedBody)
	if retryResp.Status != http.StatusCreated {
		t.Fatalf("key should be reusable after rolled back error: status=%d body=%s", retryResp.Status, retryResp.Body)
	}

	invalidResp := env.request(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": "idem-key-invalid"},
		[]byte(fmt.Sprintf(`{"merchant_id":"%s","customer_id":"%s","amount_minor":-5,"currency":"RUB"}`, merchant, customer)))
	if invalidResp.Status != http.StatusBadRequest || invalidResp.errorCode(t) != "validation_error" {
		t.Fatalf("negative amount: status=%d body=%s", invalidResp.Status, invalidResp.Body)
	}
	validAfterInvalid := env.request(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": "idem-key-invalid"},
		fixedBody)
	if validAfterInvalid.Status != http.StatusCreated {
		t.Fatalf("key should not be stored for validation error: status=%d body=%s", validAfterInvalid.Status, validAfterInvalid.Body)
	}

	// Refund idempotency.
	paymentID := first.paymentID(t)
	if resp := env.capture(paymentID); resp.Status != http.StatusOK {
		t.Fatalf("capture: status=%d body=%s", resp.Status, resp.Body)
	}
	refundHeaders := map[string]string{"Idempotency-Key": "refund-idem-1"}
	refundBody := []byte(`{"amount_minor":1000,"reason":"same"}`)
	r1 := env.request(http.MethodPost, "/v1/payments/"+paymentID+"/refund", refundHeaders, refundBody)
	r2 := env.request(http.MethodPost, "/v1/payments/"+paymentID+"/refund", refundHeaders, refundBody)
	if r1.Status != http.StatusCreated || r2.Status != http.StatusCreated || !bytes.Equal(r1.Body, r2.Body) {
		t.Fatalf("refund replay mismatch: r1=%d %s r2=%d %s", r1.Status, r1.Body, r2.Status, r2.Body)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM refunds WHERE payment_id = $1::uuid`, paymentID); n != 1 {
		t.Fatalf("expected 1 refund row, got %d", n)
	}
	r3 := env.request(http.MethodPost, "/v1/payments/"+paymentID+"/refund", refundHeaders, []byte(`{"amount_minor":900}`))
	if r3.Status != http.StatusUnprocessableEntity || r3.errorCode(t) != "idempotency_conflict" {
		t.Fatalf("refund key conflict: status=%d body=%s", r3.Status, r3.Body)
	}

	metricsResp = env.request(http.MethodGet, "/metrics", map[string]string{"X-Api-Key": ""}, nil)
	if !strings.Contains(string(metricsResp.Body), "idempotent_replays_total 2") {
		t.Fatalf("expected idempotent_replays_total 2, metrics:\n%s", metricsResp.Body)
	}
}

func TestIdempotencyInProgressPolling(t *testing.T) {
	env := newEnv(t, envOptions{})
	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")
	body := []byte(fmt.Sprintf(
		`{"merchant_id":"%s","customer_id":"%s","amount_minor":500,"currency":"RUB"}`,
		merchant, customer))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := sharedPool.Exec(ctx, `
		INSERT INTO idempotency_keys (scope, key, request_hash, status, expires_at)
		VALUES ('POST /v1/payments', 'in-progress-key', $1, 1, now() + interval '1 hour')
	`, canonicalHash(body)); err != nil {
		t.Fatalf("insert in-progress key: %v", err)
	}

	start := time.Now()
	resp := env.request(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": "in-progress-key"}, body)
	elapsed := time.Since(start)
	if resp.Status != http.StatusConflict || resp.errorCode(t) != "idempotency_in_progress" {
		t.Fatalf("expected idempotency_in_progress, got status=%d body=%s", resp.Status, resp.Body)
	}
	if elapsed < 1900*time.Millisecond || elapsed > 5*time.Second {
		t.Fatalf("expected ~2s polling, took %s", elapsed)
	}
}

func TestConcurrentIdempotentPayments(t *testing.T) {
	env := newEnv(t, envOptions{})
	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")
	body, err := json.Marshal(env.paymentBody(merchant, customer, 1234, "RUB"))
	if err != nil {
		t.Fatalf("marshal body: %v", err)
	}

	const workers = 100
	type result struct {
		status int
		body   []byte
		err    error
	}
	results := make([]result, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			req, err := http.NewRequest(http.MethodPost, env.apiHTTP.URL+"/v1/payments", bytes.NewReader(body))
			if err != nil {
				results[i] = result{err: err}
				return
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Api-Key", env.apiKey)
			req.Header.Set("Idempotency-Key", "concurrent-100-key")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				results[i] = result{err: err}
				return
			}
			defer resp.Body.Close()
			var buf bytes.Buffer
			if _, err := buf.ReadFrom(resp.Body); err != nil {
				results[i] = result{err: err}
				return
			}
			results[i] = result{status: resp.StatusCode, body: buf.Bytes()}
		}(i)
	}
	close(start)
	wg.Wait()

	for i, r := range results {
		if r.err != nil {
			t.Fatalf("worker %d error: %v", i, r.err)
		}
		if r.status != http.StatusCreated {
			t.Fatalf("worker %d: status=%d body=%s", i, r.status, r.body)
		}
		if !bytes.Equal(r.body, results[0].body) {
			t.Fatalf("worker %d body differs:\n%s\nvs\n%s", i, r.body, results[0].body)
		}
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM payments`); n != 1 {
		t.Fatalf("expected exactly 1 payment, got %d", n)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM idempotency_keys WHERE status = 2`); n != 1 {
		t.Fatalf("expected 1 completed idempotency key, got %d", n)
	}
	metricsResp := env.request(http.MethodGet, "/metrics", map[string]string{"X-Api-Key": ""}, nil)
	if !strings.Contains(string(metricsResp.Body), "idempotent_replays_total 99") {
		t.Fatalf("expected idempotent_replays_total 99, metrics:\n%s", metricsResp.Body)
	}
}

func TestExpiryCleanupAndRefundKeyReuse(t *testing.T) {
	env := newEnv(t, envOptions{})
	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")

	paymentID := env.mustCreatePayment("expire-me-1", merchant, customer, 1000, "RUB")
	time.Sleep(25 * time.Millisecond)
	expired, err := env.st.ExpirePayments(context.Background(), 10*time.Millisecond, 100)
	if err != nil {
		t.Fatalf("expire payments: %v", err)
	}
	if expired != 1 {
		t.Fatalf("expected 1 expired payment, got %d", expired)
	}
	if got := env.getPayment(paymentID).json(t)["status"]; got != "expired" {
		t.Fatalf("expected expired status, got %v", got)
	}
	if resp := env.capture(paymentID); resp.Status != http.StatusConflict || resp.errorCode(t) != "invalid_state_transition" {
		t.Fatalf("capture expired payment: status=%d body=%s", resp.Status, resp.Body)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM outbox WHERE event_type = 'payment.expired'`); n != 1 {
		t.Fatalf("expected 1 payment.expired outbox event, got %d", n)
	}
	again, err := env.st.ExpirePayments(context.Background(), 10*time.Millisecond, 100)
	if err != nil || again != 0 {
		t.Fatalf("second expiry sweep: count=%d err=%v", again, err)
	}

	// Cleanup removes expired idempotency keys.
	paidID := env.mustCreatePayment("ttl-key-payment", merchant, customer, 500, "RUB")
	ctx := context.Background()
	if _, err := sharedPool.Exec(ctx, `UPDATE idempotency_keys SET expires_at = now() - interval '1 minute' WHERE key = 'ttl-key-payment'`); err != nil {
		t.Fatalf("expire idempotency key: %v", err)
	}
	deleted, err := env.st.CleanupIdempotencyKeys(ctx, time.Now().UTC())
	if err != nil {
		t.Fatalf("cleanup idempotency keys: %v", err)
	}
	if deleted < 1 {
		t.Fatalf("expected at least 1 deleted idempotency key, got %d", deleted)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM idempotency_keys WHERE key = 'ttl-key-payment'`); n != 0 {
		t.Fatalf("expected key to be deleted, got %d", n)
	}

	// Payment idempotency key reuse after TTL expiry creates a new payment with
	// a distinct provider_ref (the original deterministic one is already taken).
	originalProviderRef := env.getPayment(paidID).json(t)["provider_ref"]
	reusedPayment := env.createPayment("ttl-key-payment", merchant, customer, 500, "RUB")
	if reusedPayment.Status != http.StatusCreated {
		t.Fatalf("reused payment key after TTL: status=%d body=%s", reusedPayment.Status, reusedPayment.Body)
	}
	reusedBody := reusedPayment.json(t)
	reusedID, _ := reusedBody["id"].(string)
	if reusedID == "" || reusedID == paidID {
		t.Fatalf("expected new payment id, got %q (old %q)", reusedID, paidID)
	}
	if reusedBody["status"] != "authorized" {
		t.Fatalf("expected reused payment authorized, got %v", reusedBody["status"])
	}
	if reusedBody["provider_ref"] == originalProviderRef {
		t.Fatalf("reused key must not reuse provider_ref %v", originalProviderRef)
	}
	replay := env.createPayment("ttl-key-payment", merchant, customer, 500, "RUB")
	if replay.Status != http.StatusCreated || replay.json(t)["id"] != reusedID || !bytes.Equal(replay.Body, reusedPayment.Body) {
		t.Fatalf("replay after reuse: status=%d body=%s", replay.Status, replay.Body)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM payments`); n != 3 {
		t.Fatalf("expected 3 payments after key reuse, got %d", n)
	}

	// Refund idempotency key is permanently unique per payment: reuse after
	// TTL expiry yields 409 idempotency_key_reused and no second refund.
	if resp := env.capture(paidID); resp.Status != http.StatusOK {
		t.Fatalf("capture: status=%d body=%s", resp.Status, resp.Body)
	}
	firstRefund := env.refund(paidID, "refund-reuse-key", i64(100), "first")
	if firstRefund.Status != http.StatusCreated {
		t.Fatalf("first refund: status=%d body=%s", firstRefund.Status, firstRefund.Body)
	}
	if _, err := sharedPool.Exec(ctx, `UPDATE idempotency_keys SET expires_at = now() - interval '1 minute' WHERE key = 'refund-reuse-key'`); err != nil {
		t.Fatalf("expire refund idempotency key: %v", err)
	}
	reused := env.refund(paidID, "refund-reuse-key", i64(100), "reused")
	if reused.Status != http.StatusConflict || reused.errorCode(t) != "idempotency_key_reused" {
		t.Fatalf("reused refund key: status=%d body=%s", reused.Status, reused.Body)
	}
	if n := queryCount(t, `SELECT COUNT(*) FROM refunds WHERE payment_id = $1::uuid`, paidID); n != 1 {
		t.Fatalf("expected 1 refund after key reuse attempt, got %d", n)
	}
	pay := env.getPayment(paidID).json(t)
	if pay["refunded_minor"].(float64) != 100 {
		t.Fatalf("refunded_minor changed after rejected reuse: %v", pay["refunded_minor"])
	}
}
