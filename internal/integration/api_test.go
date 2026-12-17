package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"payments-lab/internal/outbox"
)

func TestAPIErrorsAuthValidationAndObservability(t *testing.T) {
	var logBuf bytes.Buffer
	env := newEnv(t, envOptions{logBuffer: &logBuf})

	// Liveness and readiness require no API key.
	h := env.request(http.MethodGet, "/healthz", map[string]string{"X-Api-Key": ""}, nil)
	if h.Status != http.StatusOK || h.json(t)["status"] != "ok" {
		t.Fatalf("healthz: status=%d body=%s", h.Status, h.Body)
	}
	r := env.request(http.MethodGet, "/readyz", map[string]string{"X-Api-Key": ""}, nil)
	if r.Status != http.StatusOK || r.json(t)["status"] != "ready" {
		t.Fatalf("readyz: status=%d body=%s", r.Status, r.Body)
	}

	checkErrorEnvelope := func(resp apiResponse, wantStatus int, wantCode string) {
		t.Helper()
		if resp.Status != wantStatus {
			t.Fatalf("expected status %d, got %d body=%s", wantStatus, resp.Status, resp.Body)
		}
		var envl struct {
			Error struct {
				Code      string `json:"code"`
				Message   string `json:"message"`
				RequestID string `json:"request_id"`
			} `json:"error"`
		}
		if err := json.Unmarshal(resp.Body, &envl); err != nil {
			t.Fatalf("error response must be JSON: %s (%v)", resp.Body, err)
		}
		if envl.Error.Code != wantCode || envl.Error.Message == "" || envl.Error.RequestID == "" {
			t.Fatalf("unexpected error envelope: %s", resp.Body)
		}
		if resp.Header.Get("X-Request-Id") != envl.Error.RequestID {
			t.Fatalf("request_id mismatch: header=%q body=%q", resp.Header.Get("X-Request-Id"), envl.Error.RequestID)
		}
	}

	// Authentication & request id propagation.
	unauth := env.request(http.MethodGet, "/v1/ledger/trial-balance", map[string]string{
		"X-Api-Key":    "",
		"X-Request-Id": "req-custom-123",
	}, nil)
	checkErrorEnvelope(unauth, http.StatusUnauthorized, "unauthorized")
	if unauth.Header.Get("X-Request-Id") != "req-custom-123" {
		t.Fatalf("custom X-Request-Id not echoed: %q", unauth.Header.Get("X-Request-Id"))
	}
	noID := env.request(http.MethodGet, "/v1/ledger/trial-balance", map[string]string{"X-Api-Key": ""}, nil)
	checkErrorEnvelope(noID, http.StatusUnauthorized, "unauthorized")
	if _, err := uuid.Parse(noID.Header.Get("X-Request-Id")); err != nil {
		t.Fatalf("generated request_id is not a UUID: %q", noID.Header.Get("X-Request-Id"))
	}
	longID := env.request(http.MethodGet, "/v1/ledger/trial-balance", map[string]string{
		"X-Api-Key":    "",
		"X-Request-Id": strings.Repeat("x", 200),
	}, nil)
	checkErrorEnvelope(longID, http.StatusUnauthorized, "unauthorized")
	if longID.Header.Get("X-Request-Id") == strings.Repeat("x", 200) {
		t.Fatalf("too long X-Request-Id must be replaced")
	}
	if _, err := uuid.Parse(longID.Header.Get("X-Request-Id")); err != nil {
		t.Fatalf("replacement request_id is not a UUID: %q", longID.Header.Get("X-Request-Id"))
	}

	// Unknown route and method → JSON 404/405.
	unknown := env.request(http.MethodGet, "/v1/unknown", nil, nil)
	checkErrorEnvelope(unknown, http.StatusNotFound, "not_found")
	wrongMethod := env.request(http.MethodGet, "/v1/payments", nil, nil)
	checkErrorEnvelope(wrongMethod, http.StatusMethodNotAllowed, "method_not_allowed")
	if wrongMethod.Header.Get("Allow") == "" {
		t.Fatalf("405 response should preserve Allow header")
	}

	// Account validation.
	badOwner := env.requestJSON(http.MethodPost, "/v1/accounts", nil, map[string]any{"owner_type": "partner", "currency": "RUB"})
	checkErrorEnvelope(badOwner, http.StatusBadRequest, "validation_error")
	badCurrency := env.requestJSON(http.MethodPost, "/v1/accounts", nil, map[string]any{"owner_type": "merchant", "currency": "GBP"})
	checkErrorEnvelope(badCurrency, http.StatusBadRequest, "validation_error")
	unknownField := env.request(http.MethodPost, "/v1/accounts", nil, []byte(`{"owner_type":"merchant","currency":"RUB","extra":1}`))
	checkErrorEnvelope(unknownField, http.StatusBadRequest, "validation_error")
	badJSON := env.request(http.MethodPost, "/v1/accounts", nil, []byte(`{"owner_type":`))
	checkErrorEnvelope(badJSON, http.StatusBadRequest, "validation_error")
	trailing := env.request(http.MethodPost, "/v1/accounts", nil, []byte(`{"owner_type":"merchant","currency":"RUB"} {}`))
	checkErrorEnvelope(trailing, http.StatusBadRequest, "validation_error")
	tooBig := env.request(http.MethodPost, "/v1/accounts", nil, bytes.Repeat([]byte("a"), (1<<20)+10))
	checkErrorEnvelope(tooBig, http.StatusBadRequest, "validation_error")

	merchant := env.createAccount("merchant", "RUB")
	customer := env.createAccount("customer", "RUB")

	if resp := env.request(http.MethodGet, "/v1/accounts/not-a-uuid", nil, nil); resp.Status != http.StatusNotFound || resp.errorCode(t) != "account_not_found" {
		t.Fatalf("get account non-uuid: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.request(http.MethodGet, "/v1/accounts/"+uuid.NewString(), nil, nil); resp.Status != http.StatusNotFound || resp.errorCode(t) != "account_not_found" {
		t.Fatalf("get unknown account: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.request(http.MethodGet, "/v1/payments/not-a-uuid", nil, nil); resp.Status != http.StatusNotFound || resp.errorCode(t) != "payment_not_found" {
		t.Fatalf("get payment non-uuid: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.request(http.MethodGet, "/v1/payments/"+uuid.NewString(), nil, nil); resp.Status != http.StatusNotFound || resp.errorCode(t) != "payment_not_found" {
		t.Fatalf("get unknown payment: status=%d body=%s", resp.Status, resp.Body)
	}

	// Payment validation.
	if resp := env.requestJSON(http.MethodPost, "/v1/payments", nil, env.paymentBody(merchant, customer, 100, "RUB")); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("missing idempotency key: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.requestJSON(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": strings.Repeat("k", 256)},
		env.paymentBody(merchant, customer, 100, "RUB")); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("long idempotency key: status=%d body=%s", resp.Status, resp.Body)
	}
	badPaymentField := env.request(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": "val-unknown-field"},
		[]byte(fmt.Sprintf(`{"merchant_id":"%s","customer_id":"%s","amount_minor":100,"currency":"RUB","bogus":true}`, merchant, customer)))
	checkErrorEnvelope(badPaymentField, http.StatusBadRequest, "validation_error")
	if resp := env.createPayment("val-zero", merchant, customer, 0, "RUB"); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("zero amount: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.createPayment("val-too-large", merchant, customer, 100_000_001, "RUB"); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("too large amount: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.createPayment("val-currency", merchant, customer, 100, "GBP"); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("disallowed currency: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.createPayment("val-cur-mismatch", merchant, customer, 100, "USD"); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("account currency mismatch: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.createPayment("val-owner-type", customer, customer, 100, "RUB"); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("wrong account owner_type: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.createPayment("val-missing-account", uuid.NewString(), customer, 100, "RUB"); resp.Status != http.StatusNotFound || resp.errorCode(t) != "account_not_found" {
		t.Fatalf("missing merchant account: status=%d body=%s", resp.Status, resp.Body)
	}
	longDesc := env.paymentBody(merchant, customer, 100, "RUB")
	longDesc["description"] = strings.Repeat("я", 501)
	if resp := env.requestJSON(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": "val-desc-long"}, longDesc); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("description too long: status=%d body=%s", resp.Status, resp.Body)
	}
	okDesc := env.paymentBody(merchant, customer, 100, "RUB")
	okDesc["description"] = strings.Repeat("я", 500)
	if resp := env.requestJSON(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": "val-desc-ok"}, okDesc); resp.Status != http.StatusCreated {
		t.Fatalf("description 500 chars should be accepted: status=%d body=%s", resp.Status, resp.Body)
	}

	manyKeys := map[string]any{}
	for i := 0; i < 51; i++ {
		manyKeys[fmt.Sprintf("k%02d", i)] = "v"
	}
	bodyMany := env.paymentBody(merchant, customer, 100, "RUB")
	bodyMany["metadata"] = manyKeys
	if resp := env.requestJSON(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": "val-meta-keys"}, bodyMany); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("metadata too many keys: status=%d body=%s", resp.Status, resp.Body)
	}
	bigVal := env.paymentBody(merchant, customer, 100, "RUB")
	bigVal["metadata"] = map[string]any{"big": strings.Repeat("a", 4100)}
	if resp := env.requestJSON(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": "val-meta-value"}, bigVal); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("metadata value too large: status=%d body=%s", resp.Status, resp.Body)
	}
	bigTotal := env.paymentBody(merchant, customer, 100, "RUB")
	bigTotal["metadata"] = map[string]any{
		"a": strings.Repeat("a", 3500),
		"b": strings.Repeat("b", 3500),
		"c": strings.Repeat("c", 3500),
		"d": strings.Repeat("d", 3500),
		"e": strings.Repeat("e", 3500),
	}
	if resp := env.requestJSON(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": "val-meta-total"}, bigTotal); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("metadata total too large: status=%d body=%s", resp.Status, resp.Body)
	}
	badMeta := env.paymentBody(merchant, customer, 100, "RUB")
	badMeta["metadata"] = []string{"not", "object"}
	if resp := env.requestJSON(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": "val-meta-shape"}, badMeta); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("metadata not object: status=%d body=%s", resp.Status, resp.Body)
	}

	// State transitions over HTTP: cancel then capture, capture twice, refund
	// in authorized state.
	payID := env.mustCreatePayment("lifecycle-http-1", merchant, customer, 2000, "RUB")
	if resp := env.refund(payID, "refund-authorized-1", i64(100), ""); resp.Status != http.StatusConflict || resp.errorCode(t) != "invalid_state_transition" {
		t.Fatalf("refund authorized: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.requestJSON(http.MethodPost, "/v1/payments/"+payID+"/refund", nil, map[string]any{"amount_minor": 100}); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("refund without key: status=%d body=%s", resp.Status, resp.Body)
	}
	cancelResp := env.cancel(payID)
	if cancelResp.Status != http.StatusOK || cancelResp.json(t)["status"] != "canceled" {
		t.Fatalf("cancel: status=%d body=%s", cancelResp.Status, cancelResp.Body)
	}
	if resp := env.cancel(payID); resp.Status != http.StatusConflict || resp.errorCode(t) != "invalid_state_transition" {
		t.Fatalf("double cancel: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.capture(payID); resp.Status != http.StatusConflict || resp.errorCode(t) != "invalid_state_transition" {
		t.Fatalf("capture canceled: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.capture(uuid.NewString()); resp.Status != http.StatusNotFound || resp.errorCode(t) != "payment_not_found" {
		t.Fatalf("capture unknown: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.refund(uuid.NewString(), "refund-unknown-pay", i64(10), ""); resp.Status != http.StatusNotFound || resp.errorCode(t) != "payment_not_found" {
		t.Fatalf("refund unknown: status=%d body=%s", resp.Status, resp.Body)
	}
	capturedID := env.mustCreatePayment("lifecycle-http-2", merchant, customer, 3000, "RUB")
	if resp := env.capture(capturedID); resp.Status != http.StatusOK {
		t.Fatalf("capture: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.refund(capturedID, "refund-zero", i64(0), ""); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("refund zero: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.refund(capturedID, "refund-too-much", i64(3001), ""); resp.Status != http.StatusConflict || resp.errorCode(t) != "insufficient_funds" {
		t.Fatalf("refund too much: status=%d body=%s", resp.Status, resp.Body)
	}
	why := "reason " + strings.Repeat("x", 501)
	if resp := env.refund(capturedID, "refund-long-reason", i64(10), why); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("refund long reason: status=%d body=%s", resp.Status, resp.Body)
	}

	// Successful request with custom request id to verify JSON logs.
	req, err := http.NewRequest(http.MethodPost, env.apiHTTP.URL+"/v1/payments", bytes.NewReader([]byte(fmt.Sprintf(
		`{"merchant_id":"%s","customer_id":"%s","amount_minor":100,"currency":"RUB"}`, merchant, customer))))
	if err != nil {
		t.Fatalf("build log-check request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", env.apiKey)
	req.Header.Set("Idempotency-Key", "log-check-payment")
	req.Header.Set("X-Request-Id", "req-log-check-1")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("create payment for logs: %v", err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("create payment for logs: status=%d body=%s", res.StatusCode, body)
	}
	loggedPaymentID := apiResponse{Status: res.StatusCode, Body: body}.paymentID(t)

	lines := strings.Split(strings.TrimSpace(logBuf.String()), "\n")
	foundHTTP, foundAccount, foundPayment := false, false, false
	for _, line := range lines {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("log line is not JSON: %q (%v)", line, err)
		}
		if _, ok := entry["time"]; !ok {
			t.Fatalf("log line missing time: %s", line)
		}
		switch entry["msg"] {
		case "http request":
			if entry["request_id"] == "req-custom-123" && entry["status"].(float64) == 401 {
				foundHTTP = true
			}
		case "account created":
			if _, ok := entry["account_id"]; ok {
				foundAccount = true
			}
		case "payment authorized":
			if entry["request_id"] == "req-log-check-1" && entry["payment_id"] == loggedPaymentID {
				foundPayment = true
			}
		}
	}
	if !foundHTTP {
		t.Fatalf("missing http request log with request_id; logs:\n%s", logBuf.String())
	}
	if !foundAccount {
		t.Fatalf("missing account created log with account_id; logs:\n%s", logBuf.String())
	}
	if !foundPayment {
		t.Fatalf("missing payment authorized log with request_id+payment_id; logs:\n%s", logBuf.String())
	}

	// Metrics endpoint exposes all required metric families.
	metricsResp := env.request(http.MethodGet, "/metrics", nil, nil)
	if metricsResp.Status != http.StatusOK {
		t.Fatalf("metrics: status=%d body=%s", metricsResp.Status, metricsResp.Body)
	}
	metricsText := string(metricsResp.Body)
	for _, want := range []string{
		`payments_total{status="authorized"}`,
		`payments_total{status="captured"}`,
		`payments_total{status="canceled"}`,
		"refunds_total",
		"idempotent_replays_total",
		"outbox_attempts_total",
		"http_request_duration_seconds_bucket",
		"outbox_lag_seconds ",
		"dlq_size ",
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metricsText)
		}
	}
}

func TestRateLimitRedisAndFailOpen(t *testing.T) {
	if testRedisURL == "" {
		t.Skip("TEST_REDIS_URL is empty")
	}
	apiKey := "rl-" + uuid.NewString()
	env := newEnv(t, envOptions{rateLimitRPS: 2, redisURL: testRedisURL, apiKey: apiKey})

	seen429 := false
	seen200 := false
	for attempt := 0; attempt < 5 && !seen429; attempt++ {
		for i := 0; i < 15; i++ {
			resp := env.request(http.MethodGet, "/v1/ledger/trial-balance", nil, nil)
			switch resp.Status {
			case http.StatusOK:
				seen200 = true
			case http.StatusTooManyRequests:
				seen429 = true
				if resp.errorCode(t) != "rate_limited" {
					t.Fatalf("unexpected 429 body: %s", resp.Body)
				}
				if resp.Header.Get("Retry-After") != "1" {
					t.Fatalf("expected Retry-After header on 429: %v", resp.Header)
				}
			default:
				t.Fatalf("unexpected rate limit status %d body=%s", resp.Status, resp.Body)
			}
		}
	}
	if !seen429 || !seen200 {
		t.Fatalf("expected both allowed and rate-limited responses (seen429=%v seen200=%v)", seen429, seen200)
	}

	// Redis failure fails open (request is not blocked by the limiter).
	opts, err := redis.ParseURL(testRedisURL)
	if err != nil {
		t.Fatalf("parse redis url: %v", err)
	}
	opts.Addr = "127.0.0.1:1"
	opts.DialTimeout = 100 * time.Millisecond
	opts.ReadTimeout = 100 * time.Millisecond
	opts.WriteTimeout = 100 * time.Millisecond
	brokenRedis := redis.NewClient(opts)
	t.Cleanup(func() { _ = brokenRedis.Close() })
	envBroken := newEnv(t, envOptions{rateLimitRPS: 1, skipPurge: true, noMock: true})
	envBroken.cfg.RedisURL = testRedisURL
	srv := envBroken.newAPIServerWithQueue(envBroken.q, brokenRedis)
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/ledger/trial-balance", nil)
	req.Header.Set("X-Api-Key", envBroken.apiKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("fail-open request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected fail-open 200, got %d body=%s", resp.StatusCode, b)
	}
}

func TestMockWebhookSignatureDedupeAndAdmin(t *testing.T) {
	env := newEnv(t, envOptions{})
	secret := env.cfg.WebhookSecret
	mockURL := env.mockHTTP.URL

	post := func(body []byte, headers map[string]string) (int, map[string]any) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, mockURL+"/hook", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("build mock request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("mock request: %v", err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		var out map[string]any
		_ = json.Unmarshal(raw, &out)
		return resp.StatusCode, out
	}

	body := []byte(`{"event_id":"evt-1","event_type":"payment.captured","aggregate_type":"payment","aggregate_id":"pay-1","data":{}}`)
	eventID := uuid.NewString()
	ts := fmt.Sprintf("%d", time.Now().Unix())
	validHeaders := map[string]string{
		"X-Event-Id":        eventID,
		"X-Event-Type":      "payment.captured",
		"X-Event-Timestamp": ts,
		"X-Signature":       outbox.Sign(secret, ts, body),
	}

	if status, _ := post(body, map[string]string{"X-Event-Id": eventID}); status != http.StatusUnauthorized {
		t.Fatalf("missing signature: status=%d", status)
	}
	badHeaders := map[string]string{}
	for k, v := range validHeaders {
		badHeaders[k] = v
	}
	badHeaders["X-Signature"] = "sha256=deadbeef"
	if status, _ := post(body, badHeaders); status != http.StatusUnauthorized {
		t.Fatalf("bad signature: status=%d", status)
	}
	noEventID := map[string]string{}
	for k, v := range validHeaders {
		noEventID[k] = v
	}
	delete(noEventID, "X-Event-Id")
	if status, _ := post(body, noEventID); status != http.StatusBadRequest {
		t.Fatalf("missing event id: status=%d", status)
	}

	status, out := post(body, validHeaders)
	if status != http.StatusOK || out["duplicate"] != false || out["event_id"] != eventID {
		t.Fatalf("valid hook: status=%d body=%v", status, out)
	}
	status, out = post(body, validHeaders)
	if status != http.StatusOK || out["duplicate"] != true {
		t.Fatalf("duplicate hook: status=%d body=%v", status, out)
	}
	statsResp, err := http.Get(mockURL + "/_admin/stats")
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	statsRaw, _ := io.ReadAll(statsResp.Body)
	statsResp.Body.Close()
	var stats map[string]any
	if err := json.Unmarshal(statsRaw, &stats); err != nil {
		t.Fatalf("stats JSON: %v body=%s", err, statsRaw)
	}
	if stats["deliveries_count"].(float64) != 2 || stats["unique_effects"].(float64) != 1 ||
		stats["rejected_count"].(float64) != 2 || stats["effects"].(map[string]any)[eventID].(float64) != 2 {
		t.Fatalf("unexpected stats: %s", statsRaw)
	}

	// Reset with fail_first_n=2 then verify simulated failures.
	resetReq, _ := http.NewRequest(http.MethodPost, mockURL+"/_admin/reset", bytes.NewReader([]byte(`{"fail_first_n":2}`)))
	resetReq.Header.Set("Content-Type", "application/json")
	resetResp, err := http.DefaultClient.Do(resetReq)
	if err != nil {
		t.Fatalf("reset: %v", err)
	}
	resetRaw, _ := io.ReadAll(resetResp.Body)
	resetResp.Body.Close()
	if resetResp.StatusCode != http.StatusOK {
		t.Fatalf("reset status=%d body=%s", resetResp.StatusCode, resetRaw)
	}
	if s1, _ := post(body, validHeaders); s1 != http.StatusInternalServerError {
		t.Fatalf("expected first simulated failure 500, got %d", s1)
	}
	if s2, _ := post(body, validHeaders); s2 != http.StatusInternalServerError {
		t.Fatalf("expected second simulated failure 500, got %d", s2)
	}
	if s3, out := post(body, validHeaders); s3 != http.StatusOK || out["duplicate"] != false {
		t.Fatalf("expected success after failures, got %d %v", s3, out)
	}
	stats2 := env.mockSrv.Stats()
	if stats2.FailFirstN != 2 || stats2.FailedCount != 2 || stats2.DeliveriesCount != 1 || stats2.UniqueEffects != 1 {
		t.Fatalf("unexpected stats after reset: %+v", stats2)
	}

	// Invalid reset JSON.
	badReset, _ := http.NewRequest(http.MethodPost, mockURL+"/_admin/reset", bytes.NewReader([]byte(`{bad`)))
	badReset.Header.Set("Content-Type", "application/json")
	badResp, err := http.DefaultClient.Do(badReset)
	if err != nil {
		t.Fatalf("bad reset: %v", err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad reset status=%d", badResp.StatusCode)
	}

	health, err := http.Get(mockURL + "/healthz")
	if err != nil {
		t.Fatalf("mock health: %v", err)
	}
	health.Body.Close()
	if health.StatusCode != http.StatusOK {
		t.Fatalf("mock health status=%d", health.StatusCode)
	}
}
