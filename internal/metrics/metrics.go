// Package metrics defines Prometheus metrics shared by the API and worker.
package metrics

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics owns a dedicated Prometheus registry per process.
type Metrics struct {
	Registry *prometheus.Registry

	PaymentsTotal     *prometheus.CounterVec
	RefundsTotal      prometheus.Counter
	IdempotentReplays prometheus.Counter
	OutboxAttempts    prometheus.Counter
	HTTPDuration      *prometheus.HistogramVec

	// OutboxLag and DLQSize are populated in-process by the worker. In the API
	// process they are nil and served by DBCollector instead.
	OutboxLag prometheus.Gauge
	DLQSize   prometheus.Gauge
}

func newBase() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{Registry: reg}
	m.PaymentsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payments_total",
		Help: "Total number of payment state transitions by resulting status.",
	}, []string{"status"})
	m.RefundsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "refunds_total",
		Help: "Total number of successful refunds.",
	})
	m.IdempotentReplays = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "idempotent_replays_total",
		Help: "Total number of replayed idempotent responses.",
	})
	m.OutboxAttempts = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "outbox_attempts_total",
		Help: "Total number of outbox publish failures.",
	})
	m.HTTPDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "HTTP request duration in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "route", "status"})

	reg.MustRegister(
		m.PaymentsTotal,
		m.RefundsTotal,
		m.IdempotentReplays,
		m.OutboxAttempts,
		m.HTTPDuration,
	)
	return m
}

// NewAPI builds the API-process metrics. outbox_lag_seconds and dlq_size are
// computed from the database on every scrape.
func NewAPI(pool *pgxpool.Pool) *Metrics {
	m := newBase()
	m.Registry.MustRegister(&dbCollector{pool: pool})
	return m
}

// NewWorker builds the worker-process metrics with in-process gauges.
func NewWorker() *Metrics {
	m := newBase()
	m.OutboxLag = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "outbox_lag_seconds",
		Help: "Age in seconds of the oldest unpublished outbox event.",
	})
	m.DLQSize = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dlq_size",
		Help: "Number of events currently in the dead letter queue.",
	})
	m.Registry.MustRegister(m.OutboxLag, m.DLQSize)
	return m
}

// Handler returns the HTTP handler exposing the registry.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

var (
	outboxLagDesc = prometheus.NewDesc(
		"outbox_lag_seconds",
		"Age in seconds of the oldest unpublished outbox event.",
		nil, nil,
	)
	dlqSizeDesc = prometheus.NewDesc(
		"dlq_size",
		"Number of events currently in the dead letter queue.",
		nil, nil,
	)
)

type dbCollector struct {
	pool *pgxpool.Pool
}

// Describe implements prometheus.Collector.
func (c *dbCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- outboxLagDesc
	ch <- dlqSizeDesc
}

// Collect implements prometheus.Collector by querying the outbox tables.
func (c *dbCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var lag float64
	var dlq float64
	err := c.pool.QueryRow(ctx, `
		SELECT
			COALESCE(EXTRACT(EPOCH FROM now() - MIN(created_at) FILTER (WHERE published_at IS NULL AND NOT dead)), 0)::float8,
			((SELECT COUNT(*) FROM outbox WHERE dead AND published_at IS NULL)
			 + (SELECT COUNT(*) FROM consumer_dlq))::float8
		FROM outbox
	`).Scan(&lag, &dlq)
	if err != nil {
		return
	}
	ch <- prometheus.MustNewConstMetric(outboxLagDesc, prometheus.GaugeValue, lag)
	ch <- prometheus.MustNewConstMetric(dlqSizeDesc, prometheus.GaugeValue, dlq)
}
