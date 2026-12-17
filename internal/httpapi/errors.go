package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"

	"payments-lab/internal/domain"
	"payments-lab/internal/store"
)

type errorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id"`
}

type errorEnvelope struct {
	Error errorBody `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeRawJSON(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	writeJSON(w, status, errorEnvelope{Error: errorBody{
		Code:      code,
		Message:   message,
		RequestID: requestIDFromContext(r.Context()),
	}})
}

// mapError converts domain/store errors into HTTP responses.
func (a *API) mapError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, store.ErrAccountNotFound):
		writeError(w, r, http.StatusNotFound, "account_not_found", err.Error())
	case errors.Is(err, store.ErrPaymentNotFound):
		writeError(w, r, http.StatusNotFound, "payment_not_found", err.Error())
	case errors.Is(err, store.ErrEventNotFound), errors.Is(err, store.ErrNotFound):
		writeError(w, r, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, domain.ErrValidation),
		errors.Is(err, domain.ErrInvalidAmount),
		errors.Is(err, domain.ErrInvalidCurrency),
		errors.Is(err, domain.ErrAmountOverflow):
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
	case errors.Is(err, domain.ErrInvalidTransition):
		writeError(w, r, http.StatusConflict, "invalid_state_transition", err.Error())
	case errors.Is(err, domain.ErrInsufficientFunds):
		writeError(w, r, http.StatusConflict, "insufficient_funds", err.Error())
	case errors.Is(err, store.ErrIdempotencyConflict):
		writeError(w, r, http.StatusUnprocessableEntity, "idempotency_conflict", err.Error())
	case errors.Is(err, store.ErrIdempotencyInProgress):
		writeError(w, r, http.StatusConflict, "idempotency_in_progress", err.Error())
	case errors.Is(err, store.ErrRefundKeyReused):
		writeError(w, r, http.StatusConflict, "idempotency_key_reused", err.Error())
	default:
		loggerFromContext(r.Context(), a.log).Error("unhandled request error", "error", err)
		writeError(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}
