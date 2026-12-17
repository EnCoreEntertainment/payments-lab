package domain

import "errors"

// Sentinel errors of the pure domain layer. Transport and storage layers map
// them to HTTP status codes and error codes.
var (
	ErrValidation          = errors.New("validation error")
	ErrInvalidAmount       = errors.New("invalid amount")
	ErrInvalidCurrency     = errors.New("invalid currency")
	ErrAmountOverflow      = errors.New("amount overflow")
	ErrInvalidTransition   = errors.New("invalid state transition")
	ErrInsufficientFunds   = errors.New("insufficient funds")
	ErrInvalidJournal      = errors.New("invalid journal")
	ErrUnbalancedJournal   = errors.New("unbalanced journal")
	ErrInvalidEntry        = errors.New("invalid journal entry")
	ErrIdempotencyConflict = errors.New("idempotency conflict")
)
