package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"payments-lab/internal/domain"
	"payments-lab/internal/store"
)

const (
	maxStatementBytes  = 10 << 20
	maxMultipartMemory = 4 << 20
)

func (a *API) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *API) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.store.Pool().Ping(ctx); err != nil {
		loggerFromContext(r.Context(), a.log).Error("readiness check failed", "error", err)
		writeError(w, r, http.StatusServiceUnavailable, "not_ready", "database is not available")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func validUUID(s string) bool {
	_, err := uuid.Parse(s)
	return err == nil
}

func parseLimitOffset(r *http.Request, defLimit, maxLimit int) (int, int, error) {
	limit := defLimit
	offset := 0
	if raw := r.URL.Query().Get("limit"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > maxLimit {
			return 0, 0, errors.New("limit must be between 1 and " + strconv.Itoa(maxLimit))
		}
		limit = v
	}
	if raw := r.URL.Query().Get("offset"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 0 {
			return 0, 0, errors.New("offset must be a non-negative integer")
		}
		offset = v
	}
	return limit, offset, nil
}

// ---- Accounts -----------------------------------------------------------

type createAccountRequest struct {
	OwnerType string `json:"owner_type"`
	OwnerID   string `json:"owner_id"`
	Kind      string `json:"kind"`
	Currency  string `json:"currency"`
}

func (a *API) handleCreateAccount(w http.ResponseWriter, r *http.Request) {
	body, err := readLimitedBody(r, maxBodyBytes)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	var req createAccountRequest
	if err := decodeStrictJSON(body, &req); err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid JSON body: "+err.Error())
		return
	}
	if req.OwnerType != "merchant" && req.OwnerType != "customer" {
		writeError(w, r, http.StatusBadRequest, "validation_error", "owner_type must be merchant or customer")
		return
	}
	if err := domain.ValidateCurrency(req.Currency, a.cfg.AllowedCurrencies); err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	if len(req.OwnerID) > 255 || len(req.Kind) > 64 {
		writeError(w, r, http.StatusBadRequest, "validation_error", "owner_id or kind is too long")
		return
	}
	acc, err := a.store.CreateAccount(r.Context(), req.OwnerType, req.OwnerID, req.Kind, req.Currency)
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	loggerFromContext(r.Context(), a.log).Info("account created", "account_id", acc.ID, "owner_type", acc.OwnerType)
	writeJSON(w, http.StatusCreated, acc)
}

func (a *API) handleGetAccount(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validUUID(id) {
		writeError(w, r, http.StatusNotFound, "account_not_found", "account not found")
		return
	}
	acc, err := a.store.GetAccountBalance(r.Context(), id)
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, acc)
}

// ---- Payments -----------------------------------------------------------

type createPaymentRequest struct {
	MerchantID  string          `json:"merchant_id"`
	CustomerID  string          `json:"customer_id"`
	AmountMinor int64           `json:"amount_minor"`
	Currency    string          `json:"currency"`
	Description string          `json:"description"`
	Metadata    json.RawMessage `json:"metadata"`
}

func idempotencyKeyFromRequest(r *http.Request) (string, error) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		return "", errors.New("Idempotency-Key header is required")
	}
	if len(key) > maxIdempotencyKeyLen {
		return "", errors.New("Idempotency-Key is too long")
	}
	return key, nil
}

func (a *API) handleCreatePayment(w http.ResponseWriter, r *http.Request) {
	key, err := idempotencyKeyFromRequest(r)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	body, err := readLimitedBody(r, maxBodyBytes)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	requestHash, err := canonicalJSONHash(body)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	var req createPaymentRequest
	if err := decodeStrictJSON(body, &req); err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid JSON body: "+err.Error())
		return
	}
	if err := domain.ValidateAmount(req.AmountMinor, a.cfg.MaxAmountMinor); err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	if err := domain.ValidateCurrency(req.Currency, a.cfg.AllowedCurrencies); err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	if err := validateDescription(req.Description); err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	metadataJSON, err := normalizeMetadata(req.Metadata)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	if !validUUID(req.MerchantID) || !validUUID(req.CustomerID) {
		writeError(w, r, http.StatusBadRequest, "validation_error", "merchant_id and customer_id must be UUIDs")
		return
	}

	scope := "POST " + r.URL.Path
	var createdID string
	res, err := a.store.DoIdempotent(r.Context(), scope, key, requestHash, a.cfg.IdempotencyTTL,
		func(ctx context.Context, tx pgx.Tx) (int, any, error) {
			p, err := store.CreatePaymentTx(ctx, tx, store.CreatePaymentParams{
				MerchantID:   req.MerchantID,
				CustomerID:   req.CustomerID,
				AmountMinor:  req.AmountMinor,
				Currency:     req.Currency,
				Description:  req.Description,
				MetadataJSON: metadataJSON,
				ProviderRef:  domain.ProviderRefForKey(key),
			})
			if err != nil {
				return 0, nil, err
			}
			createdID = p.ID
			return http.StatusCreated, p, nil
		})
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	logger := loggerFromContext(r.Context(), a.log)
	if res.Replayed {
		a.metrics.IdempotentReplays.Inc()
		logger.Info("idempotent replay", "scope", scope)
	} else {
		a.metrics.PaymentsTotal.WithLabelValues(string(domain.StatusAuthorized)).Inc()
		logger.Info("payment authorized", "payment_id", createdID)
	}
	writeRawJSON(w, res.Status, res.Body)
}

func (a *API) handleGetPayment(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validUUID(id) {
		writeError(w, r, http.StatusNotFound, "payment_not_found", "payment not found")
		return
	}
	p, err := a.store.GetPayment(r.Context(), id)
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (a *API) handleCapturePayment(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validUUID(id) {
		writeError(w, r, http.StatusNotFound, "payment_not_found", "payment not found")
		return
	}
	var p store.Payment
	err := store.WithTx(r.Context(), a.store.Pool(), func(tx pgx.Tx) error {
		var err error
		p, err = store.CapturePaymentTx(r.Context(), tx, id, a.cfg.FeeBPS)
		return err
	})
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	a.metrics.PaymentsTotal.WithLabelValues(string(domain.StatusCaptured)).Inc()
	loggerFromContext(r.Context(), a.log).Info("payment captured", "payment_id", p.ID)
	writeJSON(w, http.StatusOK, p)
}

func (a *API) handleCancelPayment(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validUUID(id) {
		writeError(w, r, http.StatusNotFound, "payment_not_found", "payment not found")
		return
	}
	var p store.Payment
	err := store.WithTx(r.Context(), a.store.Pool(), func(tx pgx.Tx) error {
		var err error
		p, err = store.CancelPaymentTx(r.Context(), tx, id)
		return err
	})
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	a.metrics.PaymentsTotal.WithLabelValues(string(domain.StatusCanceled)).Inc()
	loggerFromContext(r.Context(), a.log).Info("payment canceled", "payment_id", p.ID)
	writeJSON(w, http.StatusOK, p)
}

type refundRequest struct {
	AmountMinor *int64 `json:"amount_minor"`
	Reason      string `json:"reason"`
}

func (a *API) handleRefundPayment(w http.ResponseWriter, r *http.Request) {
	key, err := idempotencyKeyFromRequest(r)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	body, err := readLimitedBody(r, maxBodyBytes)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	if len(bytes.TrimSpace(body)) == 0 {
		body = []byte("{}")
	}
	requestHash, err := canonicalJSONHash(body)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	var req refundRequest
	if err := decodeStrictJSON(body, &req); err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid JSON body: "+err.Error())
		return
	}
	if utf8.RuneCountInString(req.Reason) > maxDescriptionLen {
		writeError(w, r, http.StatusBadRequest, "validation_error", "reason is too long")
		return
	}
	paymentID := r.PathValue("id")
	if !validUUID(paymentID) {
		writeError(w, r, http.StatusNotFound, "payment_not_found", "payment not found")
		return
	}

	scope := "POST " + r.URL.Path
	var result store.RefundResult
	res, err := a.store.DoIdempotent(r.Context(), scope, key, requestHash, a.cfg.IdempotencyTTL,
		func(ctx context.Context, tx pgx.Tx) (int, any, error) {
			var err error
			result, err = store.RefundPaymentTx(ctx, tx, paymentID, req.AmountMinor, req.Reason, key)
			if err != nil {
				return 0, nil, err
			}
			return http.StatusCreated, result, nil
		})
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	logger := loggerFromContext(r.Context(), a.log)
	if res.Replayed {
		a.metrics.IdempotentReplays.Inc()
		logger.Info("idempotent replay", "scope", scope)
	} else {
		a.metrics.RefundsTotal.Inc()
		a.metrics.PaymentsTotal.WithLabelValues(result.Payment.Status).Inc()
		logger.Info("refund created",
			"payment_id", result.Payment.ID, "refund_id", result.Refund.ID, "status", result.Payment.Status)
	}
	writeRawJSON(w, res.Status, res.Body)
}

// ---- Ledger -------------------------------------------------------------

func (a *API) handlePaymentLedger(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validUUID(id) {
		writeError(w, r, http.StatusNotFound, "payment_not_found", "payment not found")
		return
	}
	if _, err := a.store.GetPayment(r.Context(), id); err != nil {
		a.mapError(w, r, err)
		return
	}
	journals, err := a.store.PaymentLedger(r.Context(), id)
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		PaymentID string              `json:"payment_id"`
		Journals  []store.JournalView `json:"journals"`
	}{PaymentID: id, Journals: journals})
}

func (a *API) handleTrialBalance(w http.ResponseWriter, r *http.Request) {
	tb, err := a.store.TrialBalance(r.Context())
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, tb)
}

func (a *API) handleAccountEntries(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validUUID(id) {
		writeError(w, r, http.StatusNotFound, "not_found", "ledger account not found")
		return
	}
	limit, offset, err := parseLimitOffset(r, 100, 500)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	res, err := a.store.AccountEntries(r.Context(), id, limit, offset)
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// ---- Reconciliation -----------------------------------------------------

func (a *API) handleCreateReconciliation(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data") {
		writeError(w, r, http.StatusBadRequest, "validation_error", "multipart/form-data with a file field is required")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxStatementBytes+2<<20)
	if err := r.ParseMultipartForm(maxMultipartMemory); err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid multipart form: "+err.Error())
		return
	}
	file, fh, err := r.FormFile("file")
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", "file field is required")
		return
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxStatementBytes+1))
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", "cannot read statement file")
		return
	}
	if len(data) > maxStatementBytes {
		writeError(w, r, http.StatusBadRequest, "validation_error", "statement file is too large")
		return
	}
	filename := filepath.Base(fh.Filename)
	if filename == "" || filename == "." || filename == "/" {
		filename = "statement.csv"
	}
	periodFrom := strings.TrimSpace(r.FormValue("period_from"))
	periodTo := strings.TrimSpace(r.FormValue("period_to"))

	batchID, created, err := a.store.RunReconciliation(r.Context(), filename, data, periodFrom, periodTo)
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	report, err := a.store.GetReconciliationReport(r.Context(), batchID, 5)
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	loggerFromContext(r.Context(), a.log).Info("reconciliation processed",
		"batch_id", batchID, "created", created, "items_total", report.ItemsTotal)
	writeJSON(w, status, report)
}

func (a *API) handleGetReconciliation(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validUUID(id) {
		writeError(w, r, http.StatusNotFound, "not_found", "reconciliation batch not found")
		return
	}
	limit := 5
	if raw := r.URL.Query().Get("examples_limit"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > 50 {
			writeError(w, r, http.StatusBadRequest, "validation_error", "examples_limit must be between 1 and 50")
			return
		}
		limit = v
	}
	report, err := a.store.GetReconciliationReport(r.Context(), id, limit)
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

// ---- DLQ ----------------------------------------------------------------

func (a *API) handleListDLQ(w http.ResponseWriter, r *http.Request) {
	limit, offset, err := parseLimitOffset(r, 50, 200)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	items, total, err := a.store.ListDLQ(r.Context(), limit, offset)
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Items  []store.DLQItem `json:"items"`
		Total  int             `json:"total"`
		Limit  int             `json:"limit"`
		Offset int             `json:"offset"`
	}{Items: items, Total: total, Limit: limit, Offset: offset})
}

func (a *API) handleRedriveDLQ(w http.ResponseWriter, r *http.Request) {
	eventID := r.PathValue("event_id")
	if !validUUID(eventID) {
		writeError(w, r, http.StatusNotFound, "not_found", "dlq event not found")
		return
	}
	logger := loggerFromContext(r.Context(), a.log)

	redriven, err := a.store.RedriveOutbox(r.Context(), eventID)
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	if redriven {
		logger.Info("dlq event redriven", "event_id", eventID, "source", "outbox")
		writeJSON(w, http.StatusOK, map[string]string{"event_id": eventID, "source": "outbox", "status": "requeued"})
		return
	}

	item, err := a.store.GetConsumerDLQ(r.Context(), eventID)
	if err != nil {
		a.mapError(w, r, err)
		return
	}
	if a.queue == nil {
		writeError(w, r, http.StatusServiceUnavailable, "broker_unavailable", "rabbitmq is not configured")
		return
	}
	pubCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	headers := map[string]any{
		"x-event-id":   item.EventID,
		"x-event-type": item.EventType,
		"x-attempt":    0,
	}
	if err := a.queue.Publish(pubCtx, item.Payload, headers); err != nil {
		logger.Warn("dlq redrive publish failed", "event_id", eventID, "error", err)
		writeError(w, r, http.StatusServiceUnavailable, "broker_unavailable", "rabbitmq is not available")
		return
	}
	if err := a.store.DeleteConsumerDLQ(r.Context(), eventID); err != nil {
		a.mapError(w, r, err)
		return
	}
	logger.Info("dlq event redriven", "event_id", eventID, "source", "consumer")
	writeJSON(w, http.StatusOK, map[string]string{"event_id": eventID, "source": "consumer", "status": "requeued"})
}
