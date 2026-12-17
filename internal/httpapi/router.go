// Package httpapi provides the REST API: router, middleware and handlers.
package httpapi

import (
	"log/slog"
	"net/http"

	"github.com/redis/go-redis/v9"

	"payments-lab/internal/config"
	"payments-lab/internal/metrics"
	"payments-lab/internal/queue"
	"payments-lab/internal/store"
)

// Deps are the dependencies of the HTTP API.
type Deps struct {
	Store   *store.Store
	Config  config.Config
	Metrics *metrics.Metrics
	Queue   *queue.Client
	Redis   *redis.Client
	Logger  *slog.Logger
}

// API holds handlers and shared dependencies.
type API struct {
	store   *store.Store
	cfg     config.Config
	metrics *metrics.Metrics
	queue   *queue.Client
	redis   *redis.Client
	log     *slog.Logger
}

// NewRouter builds the fully wrapped HTTP handler.
func NewRouter(d Deps) http.Handler {
	if d.Logger == nil {
		d.Logger = slog.Default()
	}
	a := &API{
		store:   d.Store,
		cfg:     d.Config,
		metrics: d.Metrics,
		queue:   d.Queue,
		redis:   d.Redis,
		log:     d.Logger,
	}

	mux := http.NewServeMux()
	reg := func(pattern, route string, h http.HandlerFunc, protected bool) {
		var handler http.Handler = h
		if protected {
			handler = a.requireAuth(a.rateLimit(handler))
		}
		handler = a.observe(route, handler)
		mux.Handle(pattern, handler)
	}

	// Service endpoints.
	mux.HandleFunc("GET /healthz", a.handleHealthz)
	mux.HandleFunc("GET /readyz", a.handleReadyz)
	mux.Handle("GET /metrics", d.Metrics.Handler())

	// Protected API.
	reg("POST /v1/accounts", "POST /v1/accounts", a.handleCreateAccount, true)
	reg("GET /v1/accounts/{id}", "GET /v1/accounts/{id}", a.handleGetAccount, true)

	reg("POST /v1/payments", "POST /v1/payments", a.handleCreatePayment, true)
	reg("GET /v1/payments/{id}", "GET /v1/payments/{id}", a.handleGetPayment, true)
	reg("POST /v1/payments/{id}/capture", "POST /v1/payments/{id}/capture", a.handleCapturePayment, true)
	reg("POST /v1/payments/{id}/refund", "POST /v1/payments/{id}/refund", a.handleRefundPayment, true)
	reg("POST /v1/payments/{id}/cancel", "POST /v1/payments/{id}/cancel", a.handleCancelPayment, true)
	reg("GET /v1/payments/{id}/ledger", "GET /v1/payments/{id}/ledger", a.handlePaymentLedger, true)

	reg("GET /v1/ledger/trial-balance", "GET /v1/ledger/trial-balance", a.handleTrialBalance, true)
	reg("GET /v1/ledger/accounts/{id}/entries", "GET /v1/ledger/accounts/{id}/entries", a.handleAccountEntries, true)

	reg("POST /v1/reconciliations", "POST /v1/reconciliations", a.handleCreateReconciliation, true)
	reg("GET /v1/reconciliations/{id}", "GET /v1/reconciliations/{id}", a.handleGetReconciliation, true)

	reg("GET /v1/dlq", "GET /v1/dlq", a.handleListDLQ, true)
	reg("POST /v1/dlq/{event_id}/redrive", "POST /v1/dlq/{event_id}/redrive", a.handleRedriveDLQ, true)

	var root http.Handler = mux
	root = a.normalizeMuxErrors(root)
	root = a.recoveryMiddleware(root)
	root = a.loggingMiddleware(root)
	root = a.requestIDMiddleware(root)
	return root
}
