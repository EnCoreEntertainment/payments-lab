package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"payments-lab/internal/domain"
)

const paymentCols = `id::text, merchant_id::text, customer_id::text, amount_minor, currency::text, status,
	captured_minor, refunded_minor, fee_minor, provider_ref, description, metadata::text, created_at, updated_at`

// Payment is a payment aggregate persisted in PostgreSQL.
type Payment struct {
	ID            string          `json:"id"`
	MerchantID    string          `json:"merchant_id"`
	CustomerID    string          `json:"customer_id"`
	AmountMinor   int64           `json:"amount_minor"`
	Currency      string          `json:"currency"`
	Status        string          `json:"status"`
	CapturedMinor int64           `json:"captured_minor"`
	RefundedMinor int64           `json:"refunded_minor"`
	FeeMinor      int64           `json:"fee_minor"`
	ProviderRef   string          `json:"provider_ref"`
	Description   string          `json:"description"`
	Metadata      json.RawMessage `json:"metadata"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}

// Refund is a refund record.
type Refund struct {
	ID             string    `json:"id"`
	PaymentID      string    `json:"payment_id"`
	AmountMinor    int64     `json:"amount_minor"`
	Currency       string    `json:"currency"`
	Status         string    `json:"status"`
	IdempotencyKey string    `json:"-"`
	ExternalRef    string    `json:"external_ref"`
	Reason         string    `json:"reason"`
	CreatedAt      time.Time `json:"created_at"`
}

// RefundResult carries the updated payment and the created refund.
type RefundResult struct {
	Payment Payment `json:"payment"`
	Refund  Refund  `json:"refund"`
}

// PaymentEventData is the payload of payment.* events.
type PaymentEventData struct {
	PaymentID     string `json:"payment_id"`
	MerchantID    string `json:"merchant_id"`
	CustomerID    string `json:"customer_id"`
	Status        string `json:"status"`
	AmountMinor   int64  `json:"amount_minor"`
	Currency      string `json:"currency"`
	CapturedMinor int64  `json:"captured_minor"`
	RefundedMinor int64  `json:"refunded_minor"`
	FeeMinor      int64  `json:"fee_minor"`
	ProviderRef   string `json:"provider_ref"`
}

// RefundEventData is the payload of refund.created events.
type RefundEventData struct {
	RefundID      string `json:"refund_id"`
	PaymentID     string `json:"payment_id"`
	AmountMinor   int64  `json:"amount_minor"`
	Currency      string `json:"currency"`
	Status        string `json:"status"`
	ExternalRef   string `json:"external_ref"`
	Reason        string `json:"reason"`
	PaymentStatus string `json:"payment_status"`
	RefundedMinor int64  `json:"refunded_minor"`
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanPayment(row rowScanner) (Payment, error) {
	var p Payment
	var meta string
	err := row.Scan(
		&p.ID, &p.MerchantID, &p.CustomerID, &p.AmountMinor, &p.Currency, &p.Status,
		&p.CapturedMinor, &p.RefundedMinor, &p.FeeMinor, &p.ProviderRef, &p.Description,
		&meta, &p.CreatedAt, &p.UpdatedAt,
	)
	if err != nil {
		return Payment{}, err
	}
	p.Currency = strings.TrimSpace(p.Currency)
	if meta == "" {
		meta = "{}"
	}
	p.Metadata = json.RawMessage(meta)
	return p, nil
}

// CreatePaymentParams describes a new authorization.
type CreatePaymentParams struct {
	MerchantID   string
	CustomerID   string
	AmountMinor  int64
	Currency     string
	Description  string
	MetadataJSON string
	ProviderRef  string
}

// CreatePaymentTx inserts an authorized payment inside the caller's transaction.
func CreatePaymentTx(ctx context.Context, tx pgx.Tx, p CreatePaymentParams) (Payment, error) {
	if err := validatePartyAccountTx(ctx, tx, p.MerchantID, "merchant", p.Currency); err != nil {
		return Payment{}, err
	}
	if err := validatePartyAccountTx(ctx, tx, p.CustomerID, "customer", p.Currency); err != nil {
		return Payment{}, err
	}
	if p.MetadataJSON == "" {
		p.MetadataJSON = "{}"
	}
	id := uuid.NewString()
	// First use gets the deterministic provider_ref derived from the
	// Idempotency-Key. If that key is reused after its TTL expiry (or in the
	// theoretical case of a hash collision), ON CONFLICT lets us pick a
	// derived unique reference without aborting the surrounding transaction.
	candidates := []string{
		p.ProviderRef,
		domain.ProviderRefForKey(p.ProviderRef + ":" + id),
	}
	for _, providerRef := range candidates {
		payment, err := scanPayment(tx.QueryRow(ctx, `
			INSERT INTO payments (id, merchant_id, customer_id, amount_minor, currency, status, provider_ref, description, metadata)
			VALUES ($1::uuid, $2::uuid, $3::uuid, $4, $5, $6, $7, $8, $9::jsonb)
			ON CONFLICT (provider_ref) DO NOTHING
			RETURNING `+paymentCols,
			id, p.MerchantID, p.CustomerID, p.AmountMinor, p.Currency, string(domain.StatusAuthorized),
			providerRef, p.Description, p.MetadataJSON,
		))
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return Payment{}, fmt.Errorf("insert payment: %w", err)
		}
		return payment, nil
	}
	return Payment{}, fmt.Errorf("%w: provider_ref already exists", domain.ErrIdempotencyConflict)
}

func lockPaymentTx(ctx context.Context, tx pgx.Tx, paymentID string) (Payment, error) {
	p, err := scanPayment(tx.QueryRow(ctx, `SELECT `+paymentCols+` FROM payments WHERE id = $1::uuid FOR UPDATE`, paymentID))
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, fmt.Errorf("%w: %s", ErrPaymentNotFound, paymentID)
	}
	if err != nil {
		return Payment{}, fmt.Errorf("lock payment: %w", err)
	}
	return p, nil
}

func paymentEventData(p Payment) PaymentEventData {
	return PaymentEventData{
		PaymentID:     p.ID,
		MerchantID:    p.MerchantID,
		CustomerID:    p.CustomerID,
		Status:        p.Status,
		AmountMinor:   p.AmountMinor,
		Currency:      p.Currency,
		CapturedMinor: p.CapturedMinor,
		RefundedMinor: p.RefundedMinor,
		FeeMinor:      p.FeeMinor,
		ProviderRef:   p.ProviderRef,
	}
}

// CapturePaymentTx performs a full capture of an authorized payment:
// validates the state transition, computes the fee, updates the payment,
// writes the capture journal and the payment.captured outbox event.
func CapturePaymentTx(ctx context.Context, tx pgx.Tx, paymentID string, feeBPS int64) (Payment, error) {
	p, err := lockPaymentTx(ctx, tx, paymentID)
	if err != nil {
		return Payment{}, err
	}
	from := domain.PaymentStatus(p.Status)
	if from != domain.StatusAuthorized || !domain.CanTransition(from, domain.StatusCaptured) {
		return Payment{}, fmt.Errorf("%w: payment %s in status %s cannot be captured", domain.ErrInvalidTransition, p.ID, p.Status)
	}
	fee, err := domain.CalcFee(p.AmountMinor, feeBPS)
	if err != nil {
		return Payment{}, err
	}
	updated, err := scanPayment(tx.QueryRow(ctx, `
		UPDATE payments
		SET status = $2, captured_minor = amount_minor, fee_minor = $3, updated_at = now()
		WHERE id = $1::uuid
		RETURNING `+paymentCols,
		p.ID, string(domain.StatusCaptured), fee,
	))
	if err != nil {
		return Payment{}, fmt.Errorf("capture payment: %w", err)
	}
	journal, err := domain.BuildCaptureJournal(updated.ID, updated.MerchantID, updated.Currency, updated.AmountMinor, fee, "capture:"+updated.ID)
	if err != nil {
		return Payment{}, err
	}
	if err := insertJournalTx(ctx, tx, journal); err != nil {
		return Payment{}, err
	}
	if _, err := insertOutboxTx(ctx, tx, domain.EventPaymentCaptured, updated.ID, paymentEventData(updated)); err != nil {
		return Payment{}, err
	}
	return updated, nil
}

// CancelPaymentTx cancels an authorized payment hold.
func CancelPaymentTx(ctx context.Context, tx pgx.Tx, paymentID string) (Payment, error) {
	p, err := lockPaymentTx(ctx, tx, paymentID)
	if err != nil {
		return Payment{}, err
	}
	from := domain.PaymentStatus(p.Status)
	if !domain.CanTransition(from, domain.StatusCanceled) {
		return Payment{}, fmt.Errorf("%w: payment %s in status %s cannot be canceled", domain.ErrInvalidTransition, p.ID, p.Status)
	}
	updated, err := scanPayment(tx.QueryRow(ctx, `
		UPDATE payments SET status = $2, updated_at = now() WHERE id = $1::uuid RETURNING `+paymentCols,
		p.ID, string(domain.StatusCanceled),
	))
	if err != nil {
		return Payment{}, fmt.Errorf("cancel payment: %w", err)
	}
	if _, err := insertOutboxTx(ctx, tx, domain.EventPaymentCanceled, updated.ID, paymentEventData(updated)); err != nil {
		return Payment{}, err
	}
	return updated, nil
}

// RefundPaymentTx creates a full or partial refund. amountMinor == nil means
// "refund the remaining captured amount". The payment row is locked and the
// conditional UPDATE enforces refunded_minor + amount <= captured_minor.
func RefundPaymentTx(ctx context.Context, tx pgx.Tx, paymentID string, amountMinor *int64, reason, idempotencyKey string) (RefundResult, error) {
	p, err := lockPaymentTx(ctx, tx, paymentID)
	if err != nil {
		return RefundResult{}, err
	}
	from := domain.PaymentStatus(p.Status)
	if from != domain.StatusCaptured && from != domain.StatusPartiallyRefunded {
		return RefundResult{}, fmt.Errorf("%w: payment %s in status %s cannot be refunded", domain.ErrInvalidTransition, p.ID, p.Status)
	}
	amount := p.CapturedMinor - p.RefundedMinor
	if amountMinor != nil {
		amount = *amountMinor
	}
	if err := domain.ValidateRefund(from, amount, p.CapturedMinor, p.RefundedMinor); err != nil {
		return RefundResult{}, err
	}
	nextStatus, err := domain.NextRefundStatus(p.CapturedMinor, p.RefundedMinor+amount)
	if err != nil {
		return RefundResult{}, err
	}

	updated, err := scanPayment(tx.QueryRow(ctx, `
		UPDATE payments
		SET refunded_minor = refunded_minor + $2, status = $3, updated_at = now()
		WHERE id = $1::uuid
		  AND status IN ('captured', 'partially_refunded')
		  AND refunded_minor + $2 <= captured_minor
		RETURNING `+paymentCols,
		p.ID, amount, string(nextStatus),
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return RefundResult{}, fmt.Errorf("%w: refund %d exceeds remaining captured amount", domain.ErrInsufficientFunds, amount)
	}
	if err != nil {
		return RefundResult{}, fmt.Errorf("update payment on refund: %w", err)
	}

	refundID := uuid.NewString()
	externalRef := domain.RefundExternalRef(updated.ProviderRef, idempotencyKey)
	var refund Refund
	err = tx.QueryRow(ctx, `
		INSERT INTO refunds (id, payment_id, amount_minor, currency, status, idempotency_key, external_ref, reason)
		VALUES ($1::uuid, $2::uuid, $3, $4, 'succeeded', $5, $6, $7)
		RETURNING id::text, payment_id::text, amount_minor, currency::text, status, idempotency_key, external_ref, reason, created_at
	`, refundID, updated.ID, amount, updated.Currency, idempotencyKey, externalRef, reason).Scan(
		&refund.ID, &refund.PaymentID, &refund.AmountMinor, &refund.Currency, &refund.Status,
		&refund.IdempotencyKey, &refund.ExternalRef, &refund.Reason, &refund.CreatedAt,
	)
	if err != nil {
		if isUniqueViolation(err, "refunds_payment_id_idempotency_key_key") {
			return RefundResult{}, fmt.Errorf("%w: %s", ErrRefundKeyReused, idempotencyKey)
		}
		return RefundResult{}, fmt.Errorf("insert refund: %w", err)
	}
	refund.Currency = strings.TrimSpace(refund.Currency)

	journal, err := domain.BuildRefundJournal(updated.ID, updated.MerchantID, updated.Currency, amount, "refund:"+refund.ID)
	if err != nil {
		return RefundResult{}, err
	}
	if err := insertJournalTx(ctx, tx, journal); err != nil {
		return RefundResult{}, err
	}
	eventData := RefundEventData{
		RefundID:      refund.ID,
		PaymentID:     updated.ID,
		AmountMinor:   refund.AmountMinor,
		Currency:      refund.Currency,
		Status:        refund.Status,
		ExternalRef:   refund.ExternalRef,
		Reason:        refund.Reason,
		PaymentStatus: updated.Status,
		RefundedMinor: updated.RefundedMinor,
	}
	if _, err := insertOutboxTx(ctx, tx, domain.EventRefundCreated, updated.ID, eventData); err != nil {
		return RefundResult{}, err
	}
	return RefundResult{Payment: updated, Refund: refund}, nil
}

// ExpirePayments transitions authorized payments older than ttl to expired and
// emits payment.expired events in the same transaction.
func (s *Store) ExpirePayments(ctx context.Context, ttl time.Duration, limit int) (int, error) {
	if limit <= 0 {
		limit = 100
	}
	cutoff := time.Now().UTC().Add(-ttl)
	processed := 0
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT `+paymentCols+`
			FROM payments
			WHERE status = 'authorized' AND created_at < $1
			ORDER BY created_at
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		`, cutoff, limit)
		if err != nil {
			return fmt.Errorf("select payments to expire: %w", err)
		}
		var candidates []Payment
		for rows.Next() {
			p, err := scanPayment(rows)
			if err != nil {
				rows.Close()
				return fmt.Errorf("scan payment to expire: %w", err)
			}
			candidates = append(candidates, p)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, p := range candidates {
			if !domain.CanTransition(domain.PaymentStatus(p.Status), domain.StatusExpired) {
				continue
			}
			updated, err := scanPayment(tx.QueryRow(ctx, `
				UPDATE payments SET status = $2, updated_at = now() WHERE id = $1::uuid RETURNING `+paymentCols,
				p.ID, string(domain.StatusExpired),
			))
			if err != nil {
				return fmt.Errorf("expire payment %s: %w", p.ID, err)
			}
			if _, err := insertOutboxTx(ctx, tx, domain.EventPaymentExpired, updated.ID, paymentEventData(updated)); err != nil {
				return err
			}
			processed++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return processed, nil
}

// GetPayment loads a payment by id using the pool.
func (s *Store) GetPayment(ctx context.Context, id string) (Payment, error) {
	p, err := scanPayment(s.pool.QueryRow(ctx, `SELECT `+paymentCols+` FROM payments WHERE id = $1::uuid`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, fmt.Errorf("%w: %s", ErrPaymentNotFound, id)
	}
	if err != nil {
		return Payment{}, fmt.Errorf("select payment: %w", err)
	}
	return p, nil
}

// ListRefunds loads refunds of a payment ordered by creation time.
func (s *Store) ListRefunds(ctx context.Context, paymentID string) ([]Refund, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id::text, payment_id::text, amount_minor, currency::text, status, idempotency_key, external_ref, reason, created_at
		FROM refunds WHERE payment_id = $1::uuid ORDER BY created_at, id
	`, paymentID)
	if err != nil {
		return nil, fmt.Errorf("select refunds: %w", err)
	}
	defer rows.Close()
	refunds := make([]Refund, 0)
	for rows.Next() {
		var r Refund
		if err := rows.Scan(&r.ID, &r.PaymentID, &r.AmountMinor, &r.Currency, &r.Status,
			&r.IdempotencyKey, &r.ExternalRef, &r.Reason, &r.CreatedAt); err != nil {
			return nil, err
		}
		r.Currency = strings.TrimSpace(r.Currency)
		refunds = append(refunds, r)
	}
	return refunds, rows.Err()
}
