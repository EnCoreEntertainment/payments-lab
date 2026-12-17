// Package queue wraps RabbitMQ: topology declaration, confirmed publishing and
// resilient consumption.
package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Topology names shared by the relay, consumer and redrive endpoint.
const (
	ExchangeEvents    = "payments.events"
	ExchangeDLX       = "payments.dlx"
	QueueWebhooks     = "payments.webhooks"
	QueueDLQ          = "payments.dlq"
	RoutingKeyWebhook = "webhook"
	RoutingKeyDLQ     = "payments.dlq"
)

// RetryQueueName returns the retry queue name for a delay.
func RetryQueueName(delay time.Duration) string {
	return fmt.Sprintf("payments.retry.%dms", delay.Milliseconds())
}

// Client is a reconnecting RabbitMQ client with a confirmed publish channel.
type Client struct {
	url         string
	retryDelays []time.Duration
	log         *slog.Logger

	mu     sync.Mutex
	conn   *amqp.Connection
	pubCh  *amqp.Channel
	closed bool
}

// New creates a lazy client. Connection is established on first use.
func New(url string, retryDelays []time.Duration, logger *slog.Logger) *Client {
	if logger == nil {
		logger = slog.Default()
	}
	delays := make([]time.Duration, len(retryDelays))
	copy(delays, retryDelays)
	return &Client{url: url, retryDelays: delays, log: logger}
}

// RetryDelays returns the configured retry queue delays.
func (c *Client) RetryDelays() []time.Duration {
	return append([]time.Duration(nil), c.retryDelays...)
}

// Close closes the connection and prevents reconnects.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	if c.pubCh != nil {
		_ = c.pubCh.Close()
		c.pubCh = nil
	}
	if c.conn != nil {
		err := c.conn.Close()
		c.conn = nil
		return err
	}
	return nil
}

func (c *Client) connectLocked() error {
	if c.closed {
		return errors.New("queue client is closed")
	}
	if c.conn != nil && !c.conn.IsClosed() && c.pubCh != nil && !c.pubCh.IsClosed() {
		return nil
	}
	c.invalidateLocked()
	conn, err := amqp.DialConfig(c.url, amqp.Config{
		Heartbeat: 10 * time.Second,
		Locale:    "en_US",
		Dial: func(network, addr string) (net.Conn, error) {
			return net.DialTimeout(network, addr, 3*time.Second)
		},
	})
	if err != nil {
		return fmt.Errorf("dial rabbitmq: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("open rabbitmq channel: %w", err)
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("enable publisher confirms: %w", err)
	}
	if err := c.declareTopology(ch); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return err
	}
	c.conn = conn
	c.pubCh = ch
	return nil
}

func (c *Client) invalidateLocked() {
	if c.pubCh != nil {
		_ = c.pubCh.Close()
		c.pubCh = nil
	}
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
}

func (c *Client) declareTopology(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(ExchangeEvents, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", ExchangeEvents, err)
	}
	if err := ch.ExchangeDeclare(ExchangeDLX, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", ExchangeDLX, err)
	}
	if _, err := ch.QueueDeclare(QueueWebhooks, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    ExchangeDLX,
		"x-dead-letter-routing-key": RoutingKeyDLQ,
	}); err != nil {
		return fmt.Errorf("declare queue %s: %w", QueueWebhooks, err)
	}
	if err := ch.QueueBind(QueueWebhooks, RoutingKeyWebhook, ExchangeEvents, false, nil); err != nil {
		return fmt.Errorf("bind queue %s: %w", QueueWebhooks, err)
	}
	for _, delay := range c.retryDelays {
		name := RetryQueueName(delay)
		args := amqp.Table{
			"x-message-ttl":             int32(delay.Milliseconds()),
			"x-dead-letter-exchange":    ExchangeEvents,
			"x-dead-letter-routing-key": RoutingKeyWebhook,
		}
		if _, err := ch.QueueDeclare(name, true, false, false, false, args); err != nil {
			return fmt.Errorf("declare retry queue %s: %w", name, err)
		}
		if err := ch.QueueBind(name, name, ExchangeEvents, false, nil); err != nil {
			return fmt.Errorf("bind retry queue %s: %w", name, err)
		}
	}
	if _, err := ch.QueueDeclare(QueueDLQ, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare queue %s: %w", QueueDLQ, err)
	}
	if err := ch.QueueBind(QueueDLQ, RoutingKeyDLQ, ExchangeDLX, false, nil); err != nil {
		return fmt.Errorf("bind queue %s: %w", QueueDLQ, err)
	}
	return nil
}

func (c *Client) publish(ctx context.Context, exchange, routingKey string, body []byte, headers amqp.Table) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.connectLocked(); err != nil {
		return err
	}
	msg := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now().UTC(),
		Body:         body,
		Headers:      headers,
	}
	if headers != nil {
		if id, ok := headers["x-event-id"].(string); ok {
			msg.MessageId = id
		}
	}
	conf, err := c.pubCh.PublishWithDeferredConfirmWithContext(ctx, exchange, routingKey, false, false, msg)
	if err != nil {
		c.invalidateLocked()
		return fmt.Errorf("publish to %s/%s: %w", exchange, routingKey, err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	acked, err := conf.WaitContext(waitCtx)
	if err != nil {
		c.invalidateLocked()
		return fmt.Errorf("wait publish confirm: %w", err)
	}
	if !acked {
		return errors.New("publish nacked by broker")
	}
	return nil
}

// Publish sends an event to the main queue via the events exchange.
func (c *Client) Publish(ctx context.Context, body []byte, headers amqp.Table) error {
	return c.publish(ctx, ExchangeEvents, RoutingKeyWebhook, body, headers)
}

// PublishRetry sends an event to the TTL retry queue selected by attempt (1-based).
func (c *Client) PublishRetry(ctx context.Context, attempt int, body []byte, headers amqp.Table) error {
	if len(c.retryDelays) == 0 {
		return errors.New("no retry delays configured")
	}
	idx := attempt - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(c.retryDelays) {
		idx = len(c.retryDelays) - 1
	}
	name := RetryQueueName(c.retryDelays[idx])
	return c.publish(ctx, ExchangeEvents, name, body, headers)
}

// PublishDLQ sends a copy of an event to the payments.dlq queue.
func (c *Client) PublishDLQ(ctx context.Context, body []byte, headers amqp.Table) error {
	return c.publish(ctx, ExchangeDLX, RoutingKeyDLQ, body, headers)
}

// Delivery is a consumed message.
type Delivery struct {
	Body        []byte
	Headers     amqp.Table
	DeliveryTag uint64
	Redelivered bool
}

// Consume consumes queueName with manual ack. A nil handler error acks the
// message; a non-nil error nacks it with requeue=true. The method reconnects
// with backoff until ctx is canceled.
func (c *Client) Consume(ctx context.Context, queueName string, prefetch int, handler func(ctx context.Context, d Delivery) error) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := c.consumeOnce(ctx, queueName, prefetch, handler)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		c.log.Warn("rabbitmq consume interrupted, reconnecting", "queue", queueName, "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (c *Client) consumeOnce(ctx context.Context, queueName string, prefetch int, handler func(ctx context.Context, d Delivery) error) error {
	c.mu.Lock()
	err := c.connectLocked()
	if err != nil {
		c.mu.Unlock()
		return err
	}
	conn := c.conn
	c.mu.Unlock()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open consumer channel: %w", err)
	}
	defer ch.Close()
	if err := c.declareTopology(ch); err != nil {
		return err
	}
	if err := ch.Qos(prefetch, 0, false); err != nil {
		return fmt.Errorf("set qos: %w", err)
	}
	deliveries, err := ch.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume %s: %w", queueName, err)
	}
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case closeErr := <-closed:
			return fmt.Errorf("consumer channel closed: %v", closeErr)
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("delivery channel closed")
			}
			del := Delivery{
				Body:        d.Body,
				Headers:     d.Headers,
				DeliveryTag: d.DeliveryTag,
				Redelivered: d.Redelivered,
			}
			if hErr := handler(ctx, del); hErr != nil {
				_ = d.Nack(false, true)
			} else {
				_ = d.Ack(false)
			}
		}
	}
}

// PurgeQueue removes all messages from a queue (used by integration tests).
func (c *Client) PurgeQueue(ctx context.Context, queueName string) error {
	c.mu.Lock()
	if err := c.connectLocked(); err != nil {
		c.mu.Unlock()
		return err
	}
	conn := c.conn
	c.mu.Unlock()

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if _, err := ch.QueuePurge(queueName, false); err != nil {
		return fmt.Errorf("purge queue %s: %w", queueName, err)
	}
	return nil
}

// PurgeAll purges the main, retry and DLQ queues (used by integration tests).
func (c *Client) PurgeAll(ctx context.Context) error {
	queues := []string{QueueWebhooks, QueueDLQ}
	for _, d := range c.retryDelays {
		queues = append(queues, RetryQueueName(d))
	}
	for _, q := range queues {
		if err := c.PurgeQueue(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

// QueueDepth returns the number of messages ready in a queue.
func (c *Client) QueueDepth(ctx context.Context, queueName string) (int, error) {
	c.mu.Lock()
	if err := c.connectLocked(); err != nil {
		c.mu.Unlock()
		return 0, err
	}
	conn := c.conn
	c.mu.Unlock()

	ch, err := conn.Channel()
	if err != nil {
		return 0, err
	}
	defer ch.Close()
	q, err := ch.QueueDeclarePassive(queueName, true, false, false, false, nil)
	if err != nil {
		return 0, err
	}
	return q.Messages, nil
}
