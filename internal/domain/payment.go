package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// PaymentStatus is the lifecycle state of a payment.
type PaymentStatus string

const (
	StatusAuthorized        PaymentStatus = "authorized"
	StatusCaptured          PaymentStatus = "captured"
	StatusPartiallyRefunded PaymentStatus = "partially_refunded"
	StatusRefunded          PaymentStatus = "refunded"
	StatusCanceled          PaymentStatus = "canceled"
	StatusExpired           PaymentStatus = "expired"
	StatusFailed            PaymentStatus = "failed"
)

// AllPaymentStatuses lists every valid payment status in a stable order.
func AllPaymentStatuses() []PaymentStatus {
	return []PaymentStatus{
		StatusAuthorized,
		StatusCaptured,
		StatusPartiallyRefunded,
		StatusRefunded,
		StatusCanceled,
		StatusExpired,
		StatusFailed,
	}
}

// Valid reports whether s is a known payment status.
func (s PaymentStatus) Valid() bool {
	for _, known := range AllPaymentStatuses() {
		if s == known {
			return true
		}
	}
	return false
}

// IsTerminal reports whether no further transitions are possible.
func (s PaymentStatus) IsTerminal() bool {
	switch s {
	case StatusRefunded, StatusCanceled, StatusExpired, StatusFailed:
		return true
	default:
		return false
	}
}

// CanTransition returns true when the state machine allows from -> to.
//
//	authorized          -> captured | canceled | expired | failed
//	captured            -> partially_refunded | refunded
//	partially_refunded  -> partially_refunded | refunded
//	refunded/canceled/expired/failed -> (terminal)
func CanTransition(from, to PaymentStatus) bool {
	if !from.Valid() || !to.Valid() {
		return false
	}
	switch from {
	case StatusAuthorized:
		return to == StatusCaptured || to == StatusCanceled || to == StatusExpired || to == StatusFailed
	case StatusCaptured:
		return to == StatusPartiallyRefunded || to == StatusRefunded
	case StatusPartiallyRefunded:
		return to == StatusPartiallyRefunded || to == StatusRefunded
	default:
		return false
	}
}

// NextRefundStatus computes the payment status after refunding amount more
// from a payment with captured and already refunded amounts.
func NextRefundStatus(captured, refundedAfter int64) (PaymentStatus, error) {
	if captured <= 0 {
		return "", fmt.Errorf("%w: captured amount must be positive", ErrInvalidAmount)
	}
	if refundedAfter < 0 || refundedAfter > captured {
		return "", fmt.Errorf("%w: refunded %d out of range [0, %d]", ErrInsufficientFunds, refundedAfter, captured)
	}
	if refundedAfter == captured {
		return StatusRefunded, nil
	}
	return StatusPartiallyRefunded, nil
}

// ValidateRefund checks status and amounts of a requested refund.
// It returns ErrInvalidTransition for a wrong state and ErrInsufficientFunds
// when the refund exceeds the remaining captured amount.
func ValidateRefund(status PaymentStatus, amount, captured, refunded int64) error {
	if amount <= 0 {
		return fmt.Errorf("%w: refund amount must be positive", ErrInvalidAmount)
	}
	if status != StatusCaptured && status != StatusPartiallyRefunded {
		return fmt.Errorf("%w: cannot refund payment in status %s", ErrInvalidTransition, status)
	}
	if captured <= 0 || refunded < 0 || refunded > captured {
		return fmt.Errorf("%w: inconsistent captured/refunded amounts", ErrInsufficientFunds)
	}
	if _, err := AddInt64(refunded, amount); err != nil {
		return err
	}
	if refunded+amount > captured {
		return fmt.Errorf("%w: refund %d exceeds remaining %d", ErrInsufficientFunds, amount, captured-refunded)
	}
	if !CanTransition(status, mustRefundTarget(refunded+amount, captured)) {
		return fmt.Errorf("%w: %s cannot transition by refund", ErrInvalidTransition, status)
	}
	return nil
}

func mustRefundTarget(refundedAfter, captured int64) PaymentStatus {
	if refundedAfter == captured {
		return StatusRefunded
	}
	return StatusPartiallyRefunded
}

// ProviderRefForKey deterministically derives the demo provider reference
// from the payment Idempotency-Key. Deterministic refs make retries stable and
// allow the static reconciliation fixture to reference known keys.
func ProviderRefForKey(idempotencyKey string) string {
	sum := sha256.Sum256([]byte("payment:" + idempotencyKey))
	return "pay_" + hex.EncodeToString(sum[:])[:16]
}

// RefundExternalRef deterministically derives the external reference of a
// refund from the payment provider ref and the refund Idempotency-Key.
func RefundExternalRef(providerRef, refundKey string) string {
	sum := sha256.Sum256([]byte("refund:" + providerRef + ":" + refundKey))
	return "ref_" + hex.EncodeToString(sum[:])[:16]
}
