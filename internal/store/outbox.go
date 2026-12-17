package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"payments-lab/internal/domain"
)

// OutboxEvent is one row of the transactional outbox.
type OutboxEvent struct {
	ID            int64
	EventID       string
	AggregateType string
	AggregateID   string
	EventType     string
	Payload       []byte
	CreatedAt     time.Time
	Attempts      int
	LastError     *string
	NextAttemptAt time.Time
}

// insertOutboxTx writes an event to the outbox inside the business transaction.
func insertOutboxTx(ctx context.Context, tx pgx.Tx, eventType, aggregateID string, data any) (string, error) {
	eventID := uuid.NewString()
	now := time.Now().UTC()
	env := domain.Event{
		EventID:       eventID,
		EventType:     eventType,
		AggregateType: domain.AggregatePayment,
		AggregateID:   aggregateID,
		OccurredAt:    now,
		Data:          data,
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return "", fmt.Errorf("marshal outbox event: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox (event_id, aggregate_type, aggregate_id, event_type, payload, created_at, next_attempt_at)
		VALUES ($1::uuid, $2, $3::uuid, $4, $5::jsonb, $6, $6)
	`, eventID, env.AggregateType, aggregateID, eventType, string(payload), now); err != nil {
		return "", fmt.Errorf("insert outbox event: %w", err)
	}
	return eventID, nil
}

// OutboxBatchResult summarizes one relay cycle.
type OutboxBatchResult struct {
	Selected  int
	Published int
	Failed    int
	Dead      []OutboxEvent
}

// ProcessOutboxBatch locks up to limit due outbox rows with FOR UPDATE SKIP LOCKED,
// publishes each with the supplied callback and records success/backoff/dead.
func (s *Store) ProcessOutboxBatch(
	ctx context.Context,
	limit, maxAttempts int,
	now time.Time,
	backoff func(attempt int) time.Duration,
	publish func(ctx context.Context, ev OutboxEvent) error,
) (OutboxBatchResult, error) {
	var result OutboxBatchResult
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id, event_id::text, aggregate_type, aggregate_id::text, event_type, payload::text,
			       created_at, attempts, last_error, next_attempt_at
			FROM outbox
			WHERE published_at IS NULL AND NOT dead AND next_attempt_at <= $1
			ORDER BY id
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		`, now, limit)
		if err != nil {
			return fmt.Errorf("select outbox batch: %w", err)
		}
		var events []OutboxEvent
		for rows.Next() {
			var ev OutboxEvent
			var payload string
			if err := rows.Scan(&ev.ID, &ev.EventID, &ev.AggregateType, &ev.AggregateID, &ev.EventType,
				&payload, &ev.CreatedAt, &ev.Attempts, &ev.LastError, &ev.NextAttemptAt); err != nil {
				rows.Close()
				return fmt.Errorf("scan outbox event: %w", err)
			}
			ev.Payload = []byte(payload)
			events = append(events, ev)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		result.Selected = len(events)

		for _, ev := range events {
			if err := ctx.Err(); err != nil {
				return err
			}
			publishErr := publish(ctx, ev)
			if publishErr == nil {
				if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now(), last_error = NULL WHERE id = $1`, ev.ID); err != nil {
					return fmt.Errorf("mark outbox event published: %w", err)
				}
				result.Published++
				continue
			}
			attempts := ev.Attempts + 1
			lastErr := publishErr.Error()
			if len(lastErr) > 1000 {
				lastErr = lastErr[:1000]
			}
			result.Failed++
			if attempts >= maxAttempts {
				if _, err := tx.Exec(ctx, `
					UPDATE outbox SET attempts = $2, last_error = $3, next_attempt_at = $4, dead = true, dead_at = now()
					WHERE id = $1
				`, ev.ID, attempts, lastErr, now); err != nil {
					return fmt.Errorf("mark outbox event dead: %w", err)
				}
				ev.Attempts = attempts
				ev.LastError = &lastErr
				result.Dead = append(result.Dead, ev)
				continue
			}
			next := now.Add(backoff(attempts))
			if _, err := tx.Exec(ctx, `
				UPDATE outbox SET attempts = $2, last_error = $3, next_attempt_at = $4 WHERE id = $1
			`, ev.ID, attempts, lastErr, next); err != nil {
				return fmt.Errorf("reschedule outbox event: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return OutboxBatchResult{}, err
	}
	return result, nil
}

// DLQItem is a unified view of a dead outbox event or a consumer DLQ event.
type DLQItem struct {
	EventID     string          `json:"event_id"`
	Source      string          `json:"source"`
	EventType   string          `json:"event_type"`
	AggregateID *string         `json:"aggregate_id"`
	Attempts    int             `json:"attempts"`
	LastError   *string         `json:"last_error"`
	CreatedAt   time.Time       `json:"created_at"`
	Payload     json.RawMessage `json:"payload"`
}

// ListDLQ returns dead events from both outbox and consumer_dlq.
func (s *Store) ListDLQ(ctx context.Context, limit, offset int) ([]DLQItem, int, error) {
	var total int
	if err := s.pool.QueryRow(ctx, `
		SELECT ((SELECT COUNT(*) FROM outbox WHERE dead AND published_at IS NULL)
		      + (SELECT COUNT(*) FROM consumer_dlq))::int
	`).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count dlq: %w", err)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT event_id::text, source, event_type, aggregate_id::text, attempts, last_error, created_at, payload::text
		FROM (
			SELECT event_id, 'outbox' AS source, event_type, aggregate_id, attempts, last_error,
			       COALESCE(dead_at, created_at) AS created_at, payload, 0 AS src_order
			FROM outbox
			WHERE dead AND published_at IS NULL
			UNION ALL
			SELECT event_id, 'consumer' AS source, event_type, aggregate_id, attempts, last_error,
			       created_at, payload, 1 AS src_order
			FROM consumer_dlq
		) dlq
		ORDER BY created_at DESC, event_id
		LIMIT $1 OFFSET $2
	`, limit, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("select dlq: %w", err)
	}
	defer rows.Close()
	items := make([]DLQItem, 0)
	for rows.Next() {
		var it DLQItem
		var payload string
		if err := rows.Scan(&it.EventID, &it.Source, &it.EventType, &it.AggregateID,
			&it.Attempts, &it.LastError, &it.CreatedAt, &payload); err != nil {
			return nil, 0, err
		}
		it.Payload = json.RawMessage(payload)
		items = append(items, it)
	}
	return items, total, rows.Err()
}

// RedriveOutbox resets a dead outbox event so that the relay publishes it again.
func (s *Store) RedriveOutbox(ctx context.Context, eventID string) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE outbox
		SET attempts = 0, dead = false, dead_at = NULL, last_error = NULL, next_attempt_at = now()
		WHERE event_id = $1::uuid AND dead AND published_at IS NULL
	`, eventID)
	if err != nil {
		return false, fmt.Errorf("redrive outbox event: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// ConsumerDLQItem is a persisted consumer dead letter event.
type ConsumerDLQItem struct {
	EventID     string
	Consumer    string
	EventType   string
	AggregateID *string
	Payload     []byte
	Attempts    int
	LastError   *string
	CreatedAt   time.Time
}

// RecordConsumerDLQ upserts a consumer dead letter event.
func (s *Store) RecordConsumerDLQ(ctx context.Context, eventID, consumer, eventType string, aggregateID *string, payload []byte, attempts int, lastError string) error {
	agg := ""
	if aggregateID != nil {
		agg = *aggregateID
	}
	if len(lastError) > 1000 {
		lastError = lastError[:1000]
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO consumer_dlq (event_id, consumer, event_type, aggregate_id, payload, attempts, last_error, created_at)
		VALUES ($1::uuid, $2, $3, NULLIF($4, '')::uuid, $5::jsonb, $6, $7, now())
		ON CONFLICT (event_id) DO UPDATE
		SET attempts = EXCLUDED.attempts, last_error = EXCLUDED.last_error,
		    payload = EXCLUDED.payload, created_at = now()
	`, eventID, consumer, eventType, agg, string(payload), attempts, lastError)
	if err != nil {
		return fmt.Errorf("record consumer dlq: %w", err)
	}
	return nil
}

// GetConsumerDLQ loads a consumer dead letter event.
func (s *Store) GetConsumerDLQ(ctx context.Context, eventID string) (ConsumerDLQItem, error) {
	var it ConsumerDLQItem
	var payload string
	err := s.pool.QueryRow(ctx, `
		SELECT event_id::text, consumer, event_type, aggregate_id::text, payload::text, attempts, last_error, created_at
		FROM consumer_dlq WHERE event_id = $1::uuid
	`, eventID).Scan(&it.EventID, &it.Consumer, &it.EventType, &it.AggregateID, &payload,
		&it.Attempts, &it.LastError, &it.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return ConsumerDLQItem{}, fmt.Errorf("%w: consumer dlq event %s", ErrEventNotFound, eventID)
	}
	if err != nil {
		return ConsumerDLQItem{}, fmt.Errorf("select consumer dlq: %w", err)
	}
	it.Payload = []byte(payload)
	return it, nil
}

// DeleteConsumerDLQ removes a consumer dead letter event after successful redrive.
func (s *Store) DeleteConsumerDLQ(ctx context.Context, eventID string) error {
	if _, err := s.pool.Exec(ctx, `DELETE FROM consumer_dlq WHERE event_id = $1::uuid`, eventID); err != nil {
		return fmt.Errorf("delete consumer dlq: %w", err)
	}
	return nil
}

// IsProcessed reports whether a consumer has already processed an event.
func (s *Store) IsProcessed(ctx context.Context, eventID, consumer string) (bool, error) {
	var exists bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = $1::uuid AND consumer = $2)
	`, eventID, consumer).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("check processed event: %w", err)
	}
	return exists, nil
}

// MarkProcessed records that a consumer has processed an event.
func (s *Store) MarkProcessed(ctx context.Context, eventID, consumer string) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO processed_events (event_id, consumer) VALUES ($1::uuid, $2)
		ON CONFLICT (event_id, consumer) DO NOTHING
	`, eventID, consumer)
	if err != nil {
		return fmt.Errorf("mark processed event: %w", err)
	}
	return nil
}

// OutboxMetrics returns outbox_lag_seconds and dlq_size for worker gauges.
func (s *Store) OutboxMetrics(ctx context.Context) (lagSeconds float64, dlqSize float64, err error) {
	err = s.pool.QueryRow(ctx, `
		SELECT
			COALESCE(EXTRACT(EPOCH FROM now() - MIN(created_at) FILTER (WHERE published_at IS NULL AND NOT dead)), 0)::float8,
			((SELECT COUNT(*) FROM outbox WHERE dead AND published_at IS NULL)
			 + (SELECT COUNT(*) FROM consumer_dlq))::float8
		FROM outbox
	`).Scan(&lagSeconds, &dlqSize)
	if err != nil {
		return 0, 0, fmt.Errorf("outbox metrics query: %w", err)
	}
	return lagSeconds, dlqSize, nil
}
