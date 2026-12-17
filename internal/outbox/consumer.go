package outbox

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"payments-lab/internal/metrics"
	"payments-lab/internal/queue"
	"payments-lab/internal/store"
)

// ConsumerName is stored in processed_events.consumer.
const ConsumerName = "webhook"

// Envelope mirrors domain.Event for parsing consumed messages.
type Envelope struct {
	EventID       string          `json:"event_id"`
	EventType     string          `json:"event_type"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Data          json.RawMessage `json:"data"`
}

// WebhookSender signs and posts events with HMAC-SHA256.
type WebhookSender struct {
	url    string
	secret string
	client *http.Client
}

// NewWebhookSender creates a sender with a bounded HTTP timeout.
func NewWebhookSender(url, secret string, timeout time.Duration) *WebhookSender {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &WebhookSender{
		url:    url,
		secret: secret,
		client: &http.Client{Timeout: timeout},
	}
}

// Sign computes the X-Signature value: "sha256=" + hex(HMAC-SHA256(secret, timestamp + "." + body)).
func Sign(secret, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// Send delivers one event to the webhook endpoint. Non-2xx responses are errors.
func (s *WebhookSender) Send(ctx context.Context, env Envelope, body []byte) error {
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build webhook request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Event-Id", env.EventID)
	req.Header.Set("X-Event-Type", env.EventType)
	req.Header.Set("X-Event-Timestamp", ts)
	req.Header.Set("X-Signature", Sign(s.secret, ts, body))

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("webhook request: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
	}
	return nil
}

// ConsumerConfig tunes the webhook consumer.
type ConsumerConfig struct {
	MaxAttempts int
}

// Consumer consumes payments.webhooks, calls the webhook with HMAC, deduplicates
// via processed_events, retries through TTL queues and moves poison/exhausted
// events to the DLQ.
type Consumer struct {
	store   *store.Store
	queue   *queue.Client
	sender  *WebhookSender
	cfg     ConsumerConfig
	log     *slog.Logger
	metrics *metrics.Metrics
}

// NewConsumer creates a consumer.
func NewConsumer(st *store.Store, q *queue.Client, sender *WebhookSender, cfg ConsumerConfig, logger *slog.Logger, m *metrics.Metrics) *Consumer {
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 5
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Consumer{store: st, queue: q, sender: sender, cfg: cfg, log: logger, metrics: m}
}

// Run consumes until ctx is canceled.
func (c *Consumer) Run(ctx context.Context) error {
	return c.queue.Consume(ctx, queue.QueueWebhooks, 1, c.HandleDelivery)
}

// HandleDelivery processes one RabbitMQ delivery. A nil return acks the message;
// a non-nil return nacks it with requeue=true.
func (c *Consumer) HandleDelivery(ctx context.Context, d queue.Delivery) error {
	var env Envelope
	if err := json.Unmarshal(d.Body, &env); err != nil {
		return c.handlePoison(ctx, d, "", fmt.Sprintf("invalid event JSON: %v", err))
	}
	if _, err := uuid.Parse(env.EventID); err != nil {
		return c.handlePoison(ctx, d, "", "event_id is not a UUID")
	}
	if env.EventType == "" || env.AggregateID == "" {
		return c.handlePoison(ctx, d, env.EventID, "event_type or aggregate_id is missing")
	}

	processed, err := c.store.IsProcessed(ctx, env.EventID, ConsumerName)
	if err != nil {
		return err
	}
	if processed {
		c.log.Info("duplicate event skipped via processed_events",
			"event_id", env.EventID, "event_type", env.EventType, "payment_id", env.AggregateID)
		return nil
	}

	sendErr := c.sender.Send(ctx, env, d.Body)
	if sendErr == nil {
		if err := c.store.MarkProcessed(ctx, env.EventID, ConsumerName); err != nil {
			// Requeue: the webhook already ran, but the receiver deduplicates by X-Event-Id.
			return err
		}
		c.log.Info("webhook delivered",
			"event_id", env.EventID, "event_type", env.EventType, "payment_id", env.AggregateID)
		return nil
	}
	if ctx.Err() != nil {
		// Shutting down: requeue without burning an attempt.
		return ctx.Err()
	}

	attempts := headerInt(d.Headers, "x-attempt") + 1
	c.log.Warn("webhook delivery failed",
		"event_id", env.EventID, "event_type", env.EventType, "payment_id", env.AggregateID,
		"attempt", attempts, "error", sendErr)

	headers := cloneHeaders(d.Headers)
	headers["x-event-id"] = env.EventID
	headers["x-event-type"] = env.EventType
	headers["x-attempt"] = attempts

	if attempts >= c.cfg.MaxAttempts {
		agg := env.AggregateID
		if _, err := uuid.Parse(agg); err != nil {
			agg = ""
		}
		var aggPtr *string
		if agg != "" {
			aggPtr = &agg
		}
		if err := c.store.RecordConsumerDLQ(ctx, env.EventID, ConsumerName, env.EventType, aggPtr, d.Body, attempts, sendErr.Error()); err != nil {
			return err
		}
		if err := c.queue.PublishDLQ(ctx, d.Body, headers); err != nil {
			c.log.Warn("failed to publish consumer dead copy to payments.dlq", "event_id", env.EventID, "error", err)
		}
		c.log.Warn("event moved to consumer DLQ",
			"event_id", env.EventID, "event_type", env.EventType, "payment_id", env.AggregateID, "attempts", attempts)
		return nil
	}

	if err := c.queue.PublishRetry(ctx, attempts, d.Body, headers); err != nil {
		return err
	}
	c.log.Info("webhook retry scheduled",
		"event_id", env.EventID, "event_type", env.EventType, "attempt", attempts)
	return nil
}

func (c *Consumer) handlePoison(ctx context.Context, d queue.Delivery, eventID, reason string) error {
	c.log.Error("poison event received", "event_id", eventID, "error", reason)
	headers := cloneHeaders(d.Headers)
	headers["x-error"] = reason
	if err := c.queue.PublishDLQ(ctx, d.Body, headers); err != nil {
		c.log.Warn("failed to publish poison event to payments.dlq", "error", err)
	}
	if eventID != "" {
		if err := c.store.RecordConsumerDLQ(ctx, eventID, ConsumerName, "unknown", nil, d.Body, 0, reason); err != nil {
			return err
		}
	}
	return nil
}

func cloneHeaders(in amqp.Table) amqp.Table {
	out := make(amqp.Table, len(in)+3)
	for k, v := range in {
		out[k] = v
	}
	return out
}

func headerInt(headers amqp.Table, key string) int {
	if headers == nil {
		return 0
	}
	v, ok := headers[key]
	if !ok {
		return 0
	}
	switch n := v.(type) {
	case int:
		return n
	case int32:
		return int(n)
	case int64:
		return int(n)
	case uint32:
		return int(n)
	case string:
		parsed, err := strconv.Atoi(strings.TrimSpace(n))
		if err == nil {
			return parsed
		}
	}
	return 0
}

// ErrNotConfigured is returned when a required dependency is missing.
var ErrNotConfigured = errors.New("not configured")
