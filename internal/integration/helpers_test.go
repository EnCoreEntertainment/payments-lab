package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"

	"payments-lab/internal/config"
	"payments-lab/internal/httpapi"
	"payments-lab/internal/metrics"
	"payments-lab/internal/mockwebhook"
	"payments-lab/internal/outbox"
	"payments-lab/internal/queue"
	"payments-lab/internal/store"
)

var (
	testDatabaseURL string
	testRabbitMQURL string
	testRedisURL    string
	sharedPool      *pgxpool.Pool
)

func TestMain(m *testing.M) {
	testDatabaseURL = envOr("TEST_DATABASE_URL", "postgres://payments:payments@localhost:5432/payments_lab?sslmode=disable")
	testRabbitMQURL = envOr("TEST_RABBITMQ_URL", "amqp://payments:payments@localhost:5672/")
	if v, ok := os.LookupEnv("TEST_REDIS_URL"); ok {
		testRedisURL = strings.TrimSpace(v)
	} else {
		testRedisURL = "redis://localhost:6379/0"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := store.Connect(ctx, testDatabaseURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "integration tests require PostgreSQL at %s: %v\n", testDatabaseURL, err)
		os.Exit(1)
	}
	if err := store.Migrate(testDatabaseURL); err != nil {
		fmt.Fprintf(os.Stderr, "integration migrations failed: %v\n", err)
		pool.Close()
		os.Exit(1)
	}
	sharedPool = pool
	code := m.Run()
	pool.Close()
	os.Exit(code)
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func truncateAll(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := sharedPool.Exec(ctx, `
		TRUNCATE TABLE
			reconciliation_items,
			reconciliation_batches,
			consumer_dlq,
			processed_events,
			outbox,
			idempotency_keys,
			journal_entries,
			journal_transactions,
			ledger_accounts,
			refunds,
			payments,
			accounts
		RESTART IDENTITY CASCADE
	`)
	if err != nil {
		t.Fatalf("truncate tables: %v", err)
	}
}

type envOptions struct {
	failFirstN     int
	rateLimitRPS   int
	retryBase      time.Duration
	idempotencyTTL time.Duration
	queueURL       string
	redisURL       string
	apiKey         string
	logBuffer      *bytes.Buffer
	skipPurge      bool
	noMock         bool
}

type testEnv struct {
	t        *testing.T
	cfg      config.Config
	st       *store.Store
	m        *metrics.Metrics
	q        *queue.Client
	mockSrv  *mockwebhook.Server
	mockHTTP *httptest.Server
	apiHTTP  *httptest.Server
	logger   *slog.Logger
	apiKey   string
}

func testConfig() config.Config {
	return config.Config{
		DatabaseURL:                testDatabaseURL,
		RabbitMQURL:                testRabbitMQURL,
		APIKeys:                    []string{"test-key"},
		MaxAmountMinor:             100_000_000,
		AllowedCurrencies:          []string{"RUB", "USD", "EUR"},
		FeeBPS:                     300,
		OutboxMaxAttempts:          5,
		Port:                       8080,
		WebhookURL:                 "http://127.0.0.1:1/hook",
		WebhookSecret:              "test-webhook-secret",
		ConsumerMaxAttempts:        5,
		RetryBaseDelay:             20 * time.Millisecond,
		PaymentTTL:                 15 * time.Minute,
		IdempotencyTTL:             24 * time.Hour,
		ExpiryInterval:             time.Second,
		OutboxPollInterval:         20 * time.Millisecond,
		IdempotencyCleanupInterval: time.Minute,
		RateLimitRPS:               100,
		LogLevel:                   "info",
		MigrateOnStart:             false,
		WorkerMetricsPort:          9091,
	}
}

// newEnv builds an in-process API + worker dependencies against the real
// services. It truncates the DB and purges RabbitMQ queues unless skipPurge.
func newEnv(t *testing.T, opts envOptions) *testEnv {
	t.Helper()
	cfg := testConfig()
	if opts.rateLimitRPS > 0 {
		cfg.RateLimitRPS = opts.rateLimitRPS
	}
	if opts.retryBase > 0 {
		cfg.RetryBaseDelay = opts.retryBase
	}
	if opts.idempotencyTTL > 0 {
		cfg.IdempotencyTTL = opts.idempotencyTTL
	}
	if opts.redisURL != "" {
		cfg.RedisURL = opts.redisURL
	}
	apiKey := "test-key"
	if opts.apiKey != "" {
		apiKey = opts.apiKey
		cfg.APIKeys = []string{apiKey}
	}
	var logWriter io.Writer = io.Discard
	if opts.logBuffer != nil {
		logWriter = opts.logBuffer
	}
	logger := slog.New(slog.NewJSONHandler(logWriter, &slog.HandlerOptions{Level: slog.LevelDebug}))

	env := &testEnv{t: t, cfg: cfg, apiKey: apiKey, logger: logger}
	env.st = store.New(sharedPool)
	env.m = metrics.NewAPI(sharedPool)

	if !opts.skipPurge {
		truncateAll(t)
		q := queue.New(cfg.RabbitMQURL, cfg.RetryDelays(), logger)
		t.Cleanup(func() { _ = q.Close() })
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := q.PurgeAll(ctx); err != nil {
			cancel()
			t.Fatalf("purge rabbitmq queues: %v", err)
		}
		cancel()
		env.q = q
	} else if opts.queueURL != "" {
		env.q = queue.New(opts.queueURL, cfg.RetryDelays(), logger)
		t.Cleanup(func() { _ = env.q.Close() })
	} else {
		env.q = queue.New(cfg.RabbitMQURL, cfg.RetryDelays(), logger)
		t.Cleanup(func() { _ = env.q.Close() })
	}

	if !opts.noMock {
		env.mockSrv = mockwebhook.New(cfg.WebhookSecret, opts.failFirstN)
		env.mockHTTP = httptest.NewServer(env.mockSrv)
		t.Cleanup(env.mockHTTP.Close)
		cfg.WebhookURL = env.mockHTTP.URL + "/hook"
		env.cfg.WebhookURL = cfg.WebhookURL
	}

	var rdb *redis.Client
	if opts.redisURL != "" {
		rdb = newRedisClient(t, opts.redisURL)
		t.Cleanup(func() { _ = rdb.Close() })
	}

	router := httpapi.NewRouter(httpapi.Deps{
		Store:   env.st,
		Config:  cfg,
		Metrics: env.m,
		Queue:   env.q,
		Redis:   rdb,
		Logger:  logger,
	})
	env.apiHTTP = httptest.NewServer(router)
	t.Cleanup(env.apiHTTP.Close)
	return env
}

func newRedisClient(t *testing.T, url string) *redis.Client {
	t.Helper()
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatalf("parse redis url: %v", err)
	}
	rdb := redis.NewClient(opts)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("redis at %s is not reachable: %v", url, err)
	}
	return rdb
}

// ---- HTTP helpers -------------------------------------------------------

type apiResponse struct {
	Status int
	Body   []byte
	Header http.Header
}

func (r apiResponse) json(t *testing.T) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(r.Body, &out); err != nil {
		t.Fatalf("decode response JSON %q: %v", string(r.Body), err)
	}
	return out
}

func (r apiResponse) errorCode(t *testing.T) string {
	t.Helper()
	body := r.json(t)
	e, ok := body["error"].(map[string]any)
	if !ok {
		t.Fatalf("expected error envelope, got %s", string(r.Body))
	}
	code, _ := e["code"].(string)
	return code
}

func (r apiResponse) paymentID(t *testing.T) string {
	t.Helper()
	body := r.json(t)
	id, _ := body["id"].(string)
	if id == "" {
		t.Fatalf("response has no payment id: %s", string(r.Body))
	}
	return id
}

func (env *testEnv) request(method, path string, headers map[string]string, body []byte) apiResponse {
	env.t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, env.apiHTTP.URL+path, reader)
	if err != nil {
		env.t.Fatalf("build request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if _, ok := headers["X-Api-Key"]; !ok {
		req.Header.Set("X-Api-Key", env.apiKey)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		env.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		env.t.Fatalf("read response: %v", err)
	}
	return apiResponse{Status: resp.StatusCode, Body: respBody, Header: resp.Header.Clone()}
}

func (env *testEnv) requestJSON(method, path string, headers map[string]string, body any) apiResponse {
	env.t.Helper()
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			env.t.Fatalf("marshal request: %v", err)
		}
	}
	return env.request(method, path, headers, raw)
}

func (env *testEnv) createAccount(ownerType, currency string) string {
	env.t.Helper()
	resp := env.requestJSON(http.MethodPost, "/v1/accounts", nil, map[string]any{
		"owner_type": ownerType,
		"currency":   currency,
	})
	if resp.Status != http.StatusCreated {
		env.t.Fatalf("create %s account: status=%d body=%s", ownerType, resp.Status, resp.Body)
	}
	id, _ := resp.json(env.t)["id"].(string)
	if id == "" {
		env.t.Fatalf("account response has no id: %s", resp.Body)
	}
	return id
}

func (env *testEnv) paymentBody(merchantID, customerID string, amount int64, currency string) map[string]any {
	return map[string]any{
		"merchant_id":  merchantID,
		"customer_id":  customerID,
		"amount_minor": amount,
		"currency":     currency,
		"description":  "integration test payment",
		"metadata":     map[string]any{"order": "test"},
	}
}

func (env *testEnv) createPayment(key, merchantID, customerID string, amount int64, currency string) apiResponse {
	env.t.Helper()
	return env.requestJSON(http.MethodPost, "/v1/payments", map[string]string{"Idempotency-Key": key},
		env.paymentBody(merchantID, customerID, amount, currency))
}

func (env *testEnv) mustCreatePayment(key, merchantID, customerID string, amount int64, currency string) string {
	env.t.Helper()
	resp := env.createPayment(key, merchantID, customerID, amount, currency)
	if resp.Status != http.StatusCreated {
		env.t.Fatalf("create payment: status=%d body=%s", resp.Status, resp.Body)
	}
	return resp.paymentID(env.t)
}

func (env *testEnv) capture(paymentID string) apiResponse {
	env.t.Helper()
	return env.requestJSON(http.MethodPost, "/v1/payments/"+paymentID+"/capture", nil, nil)
}

func (env *testEnv) cancel(paymentID string) apiResponse {
	env.t.Helper()
	return env.requestJSON(http.MethodPost, "/v1/payments/"+paymentID+"/cancel", nil, nil)
}

func (env *testEnv) refund(paymentID, key string, amount *int64, reason string) apiResponse {
	env.t.Helper()
	body := map[string]any{}
	if amount != nil {
		body["amount_minor"] = *amount
	}
	if reason != "" {
		body["reason"] = reason
	}
	return env.requestJSON(http.MethodPost, "/v1/payments/"+paymentID+"/refund",
		map[string]string{"Idempotency-Key": key}, body)
}

func (env *testEnv) getPayment(paymentID string) apiResponse {
	env.t.Helper()
	return env.request(http.MethodGet, "/v1/payments/"+paymentID, nil, nil)
}

func i64(v int64) *int64 { return &v }

func (env *testEnv) uploadStatement(filename string, data []byte, fields map[string]string) apiResponse {
	env.t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for k, v := range fields {
		if err := mw.WriteField(k, v); err != nil {
			env.t.Fatalf("multipart field: %v", err)
		}
	}
	fw, err := mw.CreateFormFile("file", filename)
	if err != nil {
		env.t.Fatalf("multipart file: %v", err)
	}
	if _, err := fw.Write(data); err != nil {
		env.t.Fatalf("multipart write: %v", err)
	}
	if err := mw.Close(); err != nil {
		env.t.Fatalf("multipart close: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, env.apiHTTP.URL+"/v1/reconciliations", &buf)
	if err != nil {
		env.t.Fatalf("build multipart request: %v", err)
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-Api-Key", env.apiKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		env.t.Fatalf("upload statement: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		env.t.Fatalf("read statement response: %v", err)
	}
	return apiResponse{Status: resp.StatusCode, Body: body, Header: resp.Header.Clone()}
}

// ---- Async helpers ------------------------------------------------------

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (env *testEnv) consumerSender() *outbox.WebhookSender {
	return outbox.NewWebhookSender(env.cfg.WebhookURL, env.cfg.WebhookSecret, 2*time.Second)
}

func (env *testEnv) newConsumer() *outbox.Consumer {
	return outbox.NewConsumer(env.st, env.q, env.consumerSender(), outbox.ConsumerConfig{
		MaxAttempts: env.cfg.ConsumerMaxAttempts,
	}, env.logger, env.m)
}

// startConsumer runs the webhook consumer until the returned stop function is
// called. The stop function waits for the consumer goroutine to exit.
func (env *testEnv) startConsumer() (stop func()) {
	env.t.Helper()
	c := env.newConsumer()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = c.Run(ctx)
	}()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				env.t.Errorf("consumer did not stop within 5s")
			}
		})
	}
	env.t.Cleanup(stop)
	return stop
}

func (env *testEnv) newRelay(pub outbox.Publisher) *outbox.Relay {
	return outbox.NewRelay(env.st, pub, outbox.RelayConfig{
		PollInterval: 20 * time.Millisecond,
		BatchSize:    100,
		MaxAttempts:  env.cfg.OutboxMaxAttempts,
	}, env.logger, env.m)
}

// ---- Queue helpers ------------------------------------------------------

func (env *testEnv) queueDepth(name string) int {
	env.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	depth, err := env.q.QueueDepth(ctx, name)
	if err != nil {
		env.t.Fatalf("queue depth %s: %v", name, err)
	}
	return depth
}

// ---- Misc helpers -------------------------------------------------------

func canonicalHash(body []byte) string {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		panic(err)
	}
	canonical, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:])
}

func queryCount(t *testing.T, sql string, args ...any) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var n int
	if err := sharedPool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		t.Fatalf("query count %q: %v", sql, err)
	}
	return n
}

var errAlwaysFail = errors.New("simulated publisher failure")

// fakePublisher is a controllable outbox.Publisher for retry/DLQ tests.
type fakePublisher struct {
	mu           sync.Mutex
	fail         bool
	failDLQ      bool
	publishCalls int
	dlqCalls     int
	published    [][]byte
	dlq          [][]byte
}

func (p *fakePublisher) Publish(_ context.Context, body []byte, _ amqp.Table) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.publishCalls++
	if p.fail {
		return errAlwaysFail
	}
	p.published = append(p.published, append([]byte(nil), body...))
	return nil
}

func (p *fakePublisher) PublishDLQ(_ context.Context, body []byte, _ amqp.Table) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dlqCalls++
	if p.failDLQ {
		return errAlwaysFail
	}
	p.dlq = append(p.dlq, append([]byte(nil), body...))
	return nil
}

func (p *fakePublisher) counts() (publishCalls, dlqCalls int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.publishCalls, p.dlqCalls
}

// newAPIServerWithQueue builds an additional API server sharing the store but
// using a different queue client (e.g. an unreachable broker).
func (env *testEnv) newAPIServerWithQueue(q *queue.Client, rdb *redis.Client) *httptest.Server {
	env.t.Helper()
	router := httpapi.NewRouter(httpapi.Deps{
		Store:   env.st,
		Config:  env.cfg,
		Metrics: env.m,
		Queue:   q,
		Redis:   rdb,
		Logger:  env.logger,
	})
	srv := httptest.NewServer(router)
	env.t.Cleanup(srv.Close)
	return srv
}
