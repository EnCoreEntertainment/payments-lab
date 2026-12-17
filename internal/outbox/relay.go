// Package outbox implements the outbox relay and the webhook consumer.
package outbox

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"payments-lab/internal/metrics"
	"payments-lab/internal/store"
)

const (
	defaultBatchSize = 100
	maxBackoff       = 5 * time.Minute
)

// Publisher is the subset of the RabbitMQ client needed by the relay.
type Publisher interface {
	Publish(ctx context.Context, body []byte, headers amqp.Table) error
	PublishDLQ(ctx context.Context, body []byte, headers amqp.Table) error
}

// RelayConfig tunes the outbox relay loop.
type RelayConfig struct {
	PollInterval time.Duration
	BatchSize    int
	MaxAttempts  int
}

// Relay publishes unpublished outbox rows to RabbitMQ with retry and DLQ.
type Relay struct {
	store   *store.Store
	pub     Publisher
	cfg     RelayConfig
	log     *slog.Logger
	metrics *metrics.Metrics
	now     func() time.Time
	rand    func() float64
}

// NewRelay creates a Relay.
func NewRelay(st *store.Store, pub Publisher, cfg RelayConfig, logger *slog.Logger, m *metrics.Metrics) *Relay {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultBatchSize
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Relay{
		store:   st,
		pub:     pub,
		cfg:     cfg,
		log:     logger,
		metrics: m,
		now:     func() time.Time { return time.Now().UTC() },
		rand:    rand.Float64,
	}
}

// BackoffBase returns the exponential backoff without jitter:
// 1s, 2s, 4s, 8s, 16s, ... capped at 5 minutes.
func BackoffBase(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if attempt > 20 {
		return maxBackoff
	}
	d := time.Second << (attempt - 1)
	if d <= 0 || d > maxBackoff {
		return maxBackoff
	}
	return d
}

// Backoff applies ±20% jitter to BackoffBase. jitter must be in [0, 1).
func Backoff(attempt int, jitter float64) time.Duration {
	base := BackoffBase(attempt)
	factor := 0.8 + 0.4*jitter
	return time.Duration(float64(base) * factor)
}

// Run processes due outbox rows until ctx is canceled.
func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()
	for {
		if _, err := r.ProcessOnce(ctx); err != nil && ctx.Err() == nil {
			r.log.Error("outbox relay cycle failed", "error", err)
		}
		r.refreshMetrics(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// ProcessOnce runs a single relay cycle.
func (r *Relay) ProcessOnce(ctx context.Context) (store.OutboxBatchResult, error) {
	result, err := r.store.ProcessOutboxBatch(
		ctx,
		r.cfg.BatchSize,
		r.cfg.MaxAttempts,
		r.now(),
		func(attempt int) time.Duration { return Backoff(attempt, r.rand()) },
		func(ctx context.Context, ev store.OutboxEvent) error {
			headers := amqp.Table{
				"x-event-id":   ev.EventID,
				"x-event-type": ev.EventType,
			}
			return r.pub.Publish(ctx, ev.Payload, headers)
		},
	)
	if err != nil {
		return result, err
	}
	if result.Published > 0 {
		r.log.Info("outbox events published", "count", result.Published)
	}
	for _, ev := range result.Dead {
		r.log.Warn("outbox event moved to dead letter queue",
			"event_id", ev.EventID, "event_type", ev.EventType, "payment_id", ev.AggregateID, "attempts", ev.Attempts)
		headers := amqp.Table{
			"x-event-id":   ev.EventID,
			"x-event-type": ev.EventType,
			"x-attempt":    ev.Attempts,
		}
		// Best effort copy to the RabbitMQ DLQ; the database row is the source of truth.
		if dlqErr := r.pub.PublishDLQ(ctx, ev.Payload, headers); dlqErr != nil {
			r.log.Warn("failed to publish dead outbox copy to payments.dlq", "event_id", ev.EventID, "error", dlqErr)
		}
	}
	if r.metrics != nil && result.Failed > 0 {
		r.metrics.OutboxAttempts.Add(float64(result.Failed))
	}
	return result, nil
}

func (r *Relay) refreshMetrics(ctx context.Context) {
	if r.metrics == nil || r.metrics.OutboxLag == nil || r.metrics.DLQSize == nil {
		return
	}
	lag, dlq, err := r.store.OutboxMetrics(ctx)
	if err != nil {
		if ctx.Err() == nil {
			r.log.Debug("failed to refresh outbox metrics", "error", err)
		}
		return
	}
	r.metrics.OutboxLag.Set(lag)
	r.metrics.DLQSize.Set(dlq)
}

// RefreshMetrics exposes a one-shot gauge update for maintenance loops.
func (r *Relay) RefreshMetrics(ctx context.Context) {
	r.refreshMetrics(ctx)
}
