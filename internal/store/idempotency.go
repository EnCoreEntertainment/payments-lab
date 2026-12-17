package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// IdempotentOperation is executed inside the same transaction as the
// idempotency key insert. It returns the success HTTP status and a JSON body.
type IdempotentOperation func(ctx context.Context, tx pgx.Tx) (status int, body any, err error)

// IdempotentResult is the stored or replayed response.
type IdempotentResult struct {
	Status   int
	Body     []byte
	Replayed bool
}

// DoIdempotent implements the algorithm from §8 / §20.5:
//   - insert (scope, key) in the same transaction as the business operation;
//   - only successful (2xx) responses are committed with status=2;
//   - any operation error rolls back the transaction so the key is not stored;
//   - conflicting request hash → ErrIdempotencyConflict;
//   - completed → stored HTTP status and exact stored JSON text, Replayed=true;
//   - committed in_progress → poll up to 2s, then ErrIdempotencyInProgress.
func (s *Store) DoIdempotent(ctx context.Context, scope, key, requestHash string, ttl time.Duration, op IdempotentOperation) (IdempotentResult, error) {
	deadline := time.Now().Add(2 * time.Second)

	for {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return IdempotentResult{}, fmt.Errorf("begin idempotency tx: %w", err)
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO idempotency_keys (scope, key, request_hash, status, expires_at)
			VALUES ($1, $2, $3, 1, $4)
			ON CONFLICT (scope, key) DO NOTHING
		`, scope, key, requestHash, time.Now().UTC().Add(ttl))
		if err != nil {
			_ = tx.Rollback(ctx)
			return IdempotentResult{}, fmt.Errorf("insert idempotency key: %w", err)
		}

		if tag.RowsAffected() == 1 {
			status, resp, opErr := op(ctx, tx)
			if opErr != nil {
				_ = tx.Rollback(ctx)
				return IdempotentResult{}, opErr
			}
			raw, mErr := json.Marshal(resp)
			if mErr != nil {
				_ = tx.Rollback(ctx)
				return IdempotentResult{}, fmt.Errorf("marshal idempotent response: %w", mErr)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE idempotency_keys
				SET status = 2, response_status = $3, response_body = $4::jsonb
				WHERE scope = $1 AND key = $2
			`, scope, key, status, string(raw)); err != nil {
				_ = tx.Rollback(ctx)
				return IdempotentResult{}, fmt.Errorf("store idempotent response: %w", err)
			}
			// Read back the jsonb text representation so that the first response
			// and every replay have byte-identical bodies.
			var bodyText string
			if err := tx.QueryRow(ctx, `
				SELECT response_body::text FROM idempotency_keys WHERE scope = $1 AND key = $2
			`, scope, key).Scan(&bodyText); err != nil {
				_ = tx.Rollback(ctx)
				return IdempotentResult{}, fmt.Errorf("read stored idempotent response: %w", err)
			}
			if err := tx.Commit(ctx); err != nil {
				return IdempotentResult{}, fmt.Errorf("commit idempotency tx: %w", err)
			}
			return IdempotentResult{Status: status, Body: []byte(bodyText)}, nil
		}

		existing, err := readIdempotencyRow(ctx, tx, scope, key)
		if errors.Is(err, pgx.ErrNoRows) {
			// Key disappeared (rollback or cleanup); try to claim it again.
			_ = tx.Rollback(ctx)
			continue
		}
		if err != nil {
			_ = tx.Rollback(ctx)
			return IdempotentResult{}, fmt.Errorf("read idempotency key: %w", err)
		}
		if !existing.expiresAt.After(time.Now()) {
			if _, err := tx.Exec(ctx, `
				DELETE FROM idempotency_keys WHERE scope = $1 AND key = $2 AND expires_at <= now()
			`, scope, key); err != nil {
				_ = tx.Rollback(ctx)
				return IdempotentResult{}, fmt.Errorf("delete expired idempotency key: %w", err)
			}
			if err := tx.Commit(ctx); err != nil {
				return IdempotentResult{}, fmt.Errorf("commit expired key cleanup: %w", err)
			}
			continue
		}
		if existing.requestHash != requestHash {
			_ = tx.Rollback(ctx)
			return IdempotentResult{}, ErrIdempotencyConflict
		}
		if existing.completed() {
			_ = tx.Rollback(ctx)
			return existing.result(true), nil
		}
		_ = tx.Rollback(ctx)

		// A committed in_progress row (normally never happens because the row is
		// inserted and completed in one transaction). Poll up to 2 seconds.
		for {
			if time.Now().After(deadline) {
				return IdempotentResult{}, ErrIdempotencyInProgress
			}
			select {
			case <-ctx.Done():
				return IdempotentResult{}, ctx.Err()
			case <-time.After(50 * time.Millisecond):
			}
			row, err := readIdempotencyRow(ctx, s.pool, scope, key)
			if errors.Is(err, pgx.ErrNoRows) {
				break // vanished, retry outer loop
			}
			if err != nil {
				return IdempotentResult{}, fmt.Errorf("poll idempotency key: %w", err)
			}
			if row.requestHash != requestHash {
				return IdempotentResult{}, ErrIdempotencyConflict
			}
			if row.completed() {
				return row.result(true), nil
			}
			if !row.expiresAt.After(time.Now()) {
				break
			}
		}
	}
}

type idempotencyRow struct {
	requestHash    string
	status         int
	responseStatus *int
	responseBody   *string
	expiresAt      time.Time
}

func (r idempotencyRow) completed() bool {
	return r.status == 2 && r.responseStatus != nil && r.responseBody != nil
}

func (r idempotencyRow) result(replayed bool) IdempotentResult {
	return IdempotentResult{Status: *r.responseStatus, Body: []byte(*r.responseBody), Replayed: replayed}
}

func readIdempotencyRow(ctx context.Context, db DBTX, scope, key string) (idempotencyRow, error) {
	var r idempotencyRow
	err := db.QueryRow(ctx, `
		SELECT request_hash, status, response_status, response_body::text, expires_at
		FROM idempotency_keys WHERE scope = $1 AND key = $2
	`, scope, key).Scan(&r.requestHash, &r.status, &r.responseStatus, &r.responseBody, &r.expiresAt)
	if err != nil {
		return idempotencyRow{}, err
	}
	return r, nil
}

// CleanupIdempotencyKeys removes expired idempotency keys.
func (s *Store) CleanupIdempotencyKeys(ctx context.Context, now time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE expires_at < $1`, now)
	if err != nil {
		return 0, fmt.Errorf("cleanup idempotency keys: %w", err)
	}
	return tag.RowsAffected(), nil
}
