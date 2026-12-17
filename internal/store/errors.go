package store

import "errors"

// Storage-level sentinel errors.
var (
	ErrNotFound              = errors.New("not found")
	ErrAccountNotFound       = errors.New("account not found")
	ErrPaymentNotFound       = errors.New("payment not found")
	ErrEventNotFound         = errors.New("event not found")
	ErrIdempotencyConflict   = errors.New("idempotency conflict")
	ErrIdempotencyInProgress = errors.New("idempotency in progress")
	ErrRefundKeyReused       = errors.New("refund idempotency key already used")
)
