package store

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"payments-lab/internal/domain"
)

// Reconciliation classifications (§10).
const (
	ReconMatched              = "matched"
	ReconAmountMismatch       = "amount_mismatch"
	ReconMissingInInternal    = "missing_in_internal"
	ReconMissingInProvider    = "missing_in_provider"
	ReconDuplicateInStatement = "duplicate_in_statement"
	ReconStatusMismatch       = "status_mismatch"
)

// AllReconClassifications lists all classifications in a stable order.
func AllReconClassifications() []string {
	return []string{
		ReconMatched,
		ReconAmountMismatch,
		ReconMissingInInternal,
		ReconMissingInProvider,
		ReconDuplicateInStatement,
		ReconStatusMismatch,
	}
}

// StatementRow is one parsed CSV row of the provider statement.
type StatementRow struct {
	RowIndex    int
	ExternalRef string
	Type        string
	AmountMinor int64
	Currency    string
	OccurredAt  time.Time
	Status      string
}

var statementColumns = []string{"external_ref", "type", "amount_minor", "currency", "occurred_at", "status"}

// ParseStatementCSV parses and validates a provider statement CSV.
func ParseStatementCSV(data []byte) ([]StatementRow, error) {
	text := strings.TrimPrefix(string(data), "\ufeff")
	reader := csv.NewReader(strings.NewReader(text))
	reader.FieldsPerRecord = -1
	reader.TrimLeadingSpace = true

	header, err := reader.Read()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("%w: statement is empty", domain.ErrValidation)
		}
		return nil, fmt.Errorf("%w: read csv header: %v", domain.ErrValidation, err)
	}
	index := make(map[string]int, len(header))
	for i, h := range header {
		name := strings.ToLower(strings.TrimSpace(h))
		if _, dup := index[name]; dup {
			return nil, fmt.Errorf("%w: duplicate csv column %q", domain.ErrValidation, name)
		}
		index[name] = i
	}
	for _, col := range statementColumns {
		if _, ok := index[col]; !ok {
			return nil, fmt.Errorf("%w: missing csv column %q", domain.ErrValidation, col)
		}
	}

	var rows []StatementRow
	line := 1
	for {
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		line++
		if err != nil {
			return nil, fmt.Errorf("%w: csv line %d: %v", domain.ErrValidation, line, err)
		}
		get := func(col string) string {
			idx := index[col]
			if idx >= len(record) {
				return ""
			}
			return strings.TrimSpace(record[idx])
		}
		row := StatementRow{
			RowIndex:    line,
			ExternalRef: get("external_ref"),
			Type:        get("type"),
			Currency:    get("currency"),
			Status:      get("status"),
		}
		if row.ExternalRef == "" || len(row.ExternalRef) > 255 {
			return nil, fmt.Errorf("%w: csv line %d: invalid external_ref", domain.ErrValidation, line)
		}
		if row.Type != "payment" && row.Type != "refund" {
			return nil, fmt.Errorf("%w: csv line %d: invalid type %q", domain.ErrValidation, line, row.Type)
		}
		amount, err := strconv.ParseInt(get("amount_minor"), 10, 64)
		if err != nil || amount <= 0 {
			return nil, fmt.Errorf("%w: csv line %d: invalid amount_minor", domain.ErrValidation, line)
		}
		row.AmountMinor = amount
		if len(row.Currency) != 3 {
			return nil, fmt.Errorf("%w: csv line %d: invalid currency %q", domain.ErrValidation, line, row.Currency)
		}
		occurred, err := time.Parse(time.RFC3339, get("occurred_at"))
		if err != nil {
			return nil, fmt.Errorf("%w: csv line %d: invalid occurred_at", domain.ErrValidation, line)
		}
		row.OccurredAt = occurred
		if row.Status != "succeeded" && row.Status != "failed" {
			return nil, fmt.Errorf("%w: csv line %d: invalid status %q", domain.ErrValidation, line, row.Status)
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func expectedProviderStatus(internal string) string {
	switch internal {
	case string(domain.StatusCaptured), string(domain.StatusPartiallyRefunded), string(domain.StatusRefunded), "succeeded":
		return "succeeded"
	case string(domain.StatusCanceled), string(domain.StatusExpired), string(domain.StatusFailed):
		return "failed"
	default:
		return "pending"
	}
}

type reconItemInsert struct {
	ExternalRef    string
	InternalID     string
	Classification string
	AmountMinor    int64
	Currency       string
	Details        map[string]any
}

// RunReconciliation parses the CSV, classifies it against internal data and
// persists a batch. Idempotent by SHA-256 of the file bytes: a repeated file
// returns the existing batchID with created=false.
func (s *Store) RunReconciliation(ctx context.Context, statementFile string, data []byte, periodFrom, periodTo string) (batchID string, created bool, err error) {
	if periodFrom == "" {
		periodFrom = time.Now().UTC().Format("2006-01-02")
	}
	if periodTo == "" {
		periodTo = time.Now().UTC().Format("2006-01-02")
	}
	from, err := time.Parse("2006-01-02", periodFrom)
	if err != nil {
		return "", false, fmt.Errorf("%w: invalid period_from", domain.ErrValidation)
	}
	to, err := time.Parse("2006-01-02", periodTo)
	if err != nil {
		return "", false, fmt.Errorf("%w: invalid period_to", domain.ErrValidation)
	}
	if from.After(to) {
		return "", false, fmt.Errorf("%w: period_from must not be after period_to", domain.ErrValidation)
	}
	rows, err := ParseStatementCSV(data)
	if err != nil {
		return "", false, err
	}
	sum := sha256.Sum256(data)
	fileHash := hex.EncodeToString(sum[:])

	err = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		newID := uuid.NewString()
		tag, err := tx.Exec(ctx, `
			INSERT INTO reconciliation_batches (id, period_from, period_to, statement_file, file_hash)
			VALUES ($1::uuid, $2::date, $3::date, $4, $5)
			ON CONFLICT (file_hash) DO NOTHING
		`, newID, periodFrom, periodTo, statementFile, fileHash)
		if err != nil {
			return fmt.Errorf("insert reconciliation batch: %w", err)
		}
		if tag.RowsAffected() == 0 {
			if err := tx.QueryRow(ctx, `SELECT id::text FROM reconciliation_batches WHERE file_hash = $1`, fileHash).Scan(&batchID); err != nil {
				return fmt.Errorf("select existing reconciliation batch: %w", err)
			}
			created = false
			return nil
		}
		batchID = newID
		created = true

		items, err := classifyStatementTx(ctx, tx, rows, periodFrom, periodTo)
		if err != nil {
			return err
		}
		for _, it := range items {
			details, err := json.Marshal(it.Details)
			if err != nil {
				return fmt.Errorf("marshal reconciliation details: %w", err)
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO reconciliation_items (batch_id, external_ref, internal_id, classification, amount_minor, currency, details)
				VALUES ($1::uuid, NULLIF($2, ''), NULLIF($3, '')::uuid, $4, $5, $6, $7::jsonb)
			`, batchID, it.ExternalRef, it.InternalID, it.Classification, it.AmountMinor, it.Currency, string(details)); err != nil {
				return fmt.Errorf("insert reconciliation item: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return "", false, err
	}
	return batchID, created, nil
}

func classifyStatementTx(ctx context.Context, tx pgx.Tx, rows []StatementRow, periodFrom, periodTo string) ([]reconItemInsert, error) {
	items := make([]reconItemInsert, 0, len(rows)+4)
	seen := make(map[string]int, len(rows))
	statementRefs := make(map[string]bool, len(rows))

	for _, row := range rows {
		statementRefs[row.ExternalRef] = true
		if firstLine, dup := seen[row.ExternalRef]; dup {
			items = append(items, reconItemInsert{
				ExternalRef:    row.ExternalRef,
				Classification: ReconDuplicateInStatement,
				AmountMinor:    row.AmountMinor,
				Currency:       row.Currency,
				Details: map[string]any{
					"row_index":       row.RowIndex,
					"first_row_index": firstLine,
					"type":            row.Type,
					"status":          row.Status,
					"occurred_at":     row.OccurredAt.UTC().Format(time.RFC3339),
				},
			})
			continue
		}
		seen[row.ExternalRef] = row.RowIndex

		var internalID, internalStatus, internalCurrency string
		var expectedAmount int64
		var found bool
		switch row.Type {
		case "payment":
			err := tx.QueryRow(ctx, `
				SELECT id::text, status, currency::text,
				       CASE WHEN captured_minor > 0 THEN captured_minor ELSE amount_minor END::bigint
				FROM payments WHERE provider_ref = $1
			`, row.ExternalRef).Scan(&internalID, &internalStatus, &internalCurrency, &expectedAmount)
			if errors.Is(err, pgx.ErrNoRows) {
				found = false
			} else if err != nil {
				return nil, fmt.Errorf("lookup payment for reconciliation: %w", err)
			} else {
				found = true
			}
		case "refund":
			err := tx.QueryRow(ctx, `
				SELECT id::text, status, currency::text, amount_minor
				FROM refunds WHERE external_ref = $1
			`, row.ExternalRef).Scan(&internalID, &internalStatus, &internalCurrency, &expectedAmount)
			if errors.Is(err, pgx.ErrNoRows) {
				found = false
			} else if err != nil {
				return nil, fmt.Errorf("lookup refund for reconciliation: %w", err)
			} else {
				found = true
			}
		}
		internalCurrency = strings.TrimSpace(internalCurrency)

		if !found {
			items = append(items, reconItemInsert{
				ExternalRef:    row.ExternalRef,
				Classification: ReconMissingInInternal,
				AmountMinor:    row.AmountMinor,
				Currency:       row.Currency,
				Details: map[string]any{
					"row_index":              row.RowIndex,
					"type":                   row.Type,
					"statement_status":       row.Status,
					"statement_amount_minor": row.AmountMinor,
					"statement_currency":     row.Currency,
					"occurred_at":            row.OccurredAt.UTC().Format(time.RFC3339),
					"reason":                 row.Type + "_not_found",
				},
			})
			continue
		}

		expectedStatus := expectedProviderStatus(internalStatus)
		queryType := row.Type
		details := map[string]any{
			"row_index":              row.RowIndex,
			"type":                   queryType,
			"internal_status":        internalStatus,
			"expected_status":        expectedStatus,
			"statement_status":       row.Status,
			"expected_amount_minor":  expectedAmount,
			"statement_amount_minor": row.AmountMinor,
			"expected_currency":      internalCurrency,
			"statement_currency":     row.Currency,
			"occurred_at":            row.OccurredAt.UTC().Format(time.RFC3339),
		}
		classification := ReconMatched
		switch {
		case row.Status != expectedStatus:
			classification = ReconStatusMismatch
		case row.AmountMinor != expectedAmount || row.Currency != internalCurrency:
			classification = ReconAmountMismatch
		}
		items = append(items, reconItemInsert{
			ExternalRef:    row.ExternalRef,
			InternalID:     internalID,
			Classification: classification,
			AmountMinor:    row.AmountMinor,
			Currency:       row.Currency,
			Details:        details,
		})
	}

	// Internal settled records missing from the statement.
	payRows, err := tx.Query(ctx, `
		SELECT id::text, provider_ref, status, currency::text,
		       CASE WHEN captured_minor > 0 THEN captured_minor ELSE amount_minor END::bigint
		FROM payments
		WHERE status IN ('captured', 'partially_refunded', 'refunded')
		  AND (created_at AT TIME ZONE 'UTC')::date BETWEEN $1::date AND $2::date
		ORDER BY created_at, id
	`, periodFrom, periodTo)
	if err != nil {
		return nil, fmt.Errorf("select internal payments for reconciliation: %w", err)
	}
	for payRows.Next() {
		var id, ref, status, currency string
		var amount int64
		if err := payRows.Scan(&id, &ref, &status, &currency, &amount); err != nil {
			payRows.Close()
			return nil, err
		}
		if statementRefs[ref] {
			continue
		}
		items = append(items, reconItemInsert{
			ExternalRef:    ref,
			InternalID:     id,
			Classification: ReconMissingInProvider,
			AmountMinor:    amount,
			Currency:       strings.TrimSpace(currency),
			Details: map[string]any{
				"kind":   "payment",
				"status": status,
				"reason": "not_in_statement",
			},
		})
	}
	payRows.Close()
	if err := payRows.Err(); err != nil {
		return nil, err
	}

	refundRows, err := tx.Query(ctx, `
		SELECT id::text, external_ref, status, currency::text, amount_minor
		FROM refunds
		WHERE status = 'succeeded'
		  AND (created_at AT TIME ZONE 'UTC')::date BETWEEN $1::date AND $2::date
		ORDER BY created_at, id
	`, periodFrom, periodTo)
	if err != nil {
		return nil, fmt.Errorf("select internal refunds for reconciliation: %w", err)
	}
	for refundRows.Next() {
		var id, ref, status, currency string
		var amount int64
		if err := refundRows.Scan(&id, &ref, &status, &currency, &amount); err != nil {
			refundRows.Close()
			return nil, err
		}
		if statementRefs[ref] {
			continue
		}
		items = append(items, reconItemInsert{
			ExternalRef:    ref,
			InternalID:     id,
			Classification: ReconMissingInProvider,
			AmountMinor:    amount,
			Currency:       strings.TrimSpace(currency),
			Details: map[string]any{
				"kind":   "refund",
				"status": status,
				"reason": "not_in_statement",
			},
		})
	}
	refundRows.Close()
	if err := refundRows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

// ReconItem is one reconciliation item returned in the report.
type ReconItem struct {
	ExternalRef    *string         `json:"external_ref"`
	InternalID     *string         `json:"internal_id"`
	Classification string          `json:"classification"`
	AmountMinor    int64           `json:"amount_minor"`
	Currency       string          `json:"currency"`
	Details        json.RawMessage `json:"details"`
}

// ReconReport is the response of GET /v1/reconciliations/{id}.
type ReconReport struct {
	ID            string                 `json:"id"`
	PeriodFrom    string                 `json:"period_from"`
	PeriodTo      string                 `json:"period_to"`
	StatementFile string                 `json:"statement_file"`
	FileHash      string                 `json:"file_hash"`
	CreatedAt     time.Time              `json:"created_at"`
	Summary       map[string]int         `json:"summary"`
	ItemsTotal    int                    `json:"items_total"`
	Examples      map[string][]ReconItem `json:"examples"`
}

// GetReconciliationReport loads a batch report with summary and examples.
func (s *Store) GetReconciliationReport(ctx context.Context, batchID string, examplesLimit int) (ReconReport, error) {
	if _, err := uuid.Parse(batchID); err != nil {
		return ReconReport{}, fmt.Errorf("%w: reconciliation batch %s", ErrNotFound, batchID)
	}
	if examplesLimit <= 0 {
		examplesLimit = 5
	}
	var rep ReconReport
	err := s.pool.QueryRow(ctx, `
		SELECT id::text, period_from::text, period_to::text, statement_file, file_hash, created_at
		FROM reconciliation_batches WHERE id = $1::uuid
	`, batchID).Scan(&rep.ID, &rep.PeriodFrom, &rep.PeriodTo, &rep.StatementFile, &rep.FileHash, &rep.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReconReport{}, fmt.Errorf("%w: reconciliation batch %s", ErrNotFound, batchID)
	}
	if err != nil {
		return ReconReport{}, fmt.Errorf("select reconciliation batch: %w", err)
	}
	rep.Summary = make(map[string]int, len(AllReconClassifications()))
	for _, c := range AllReconClassifications() {
		rep.Summary[c] = 0
	}
	rows, err := s.pool.Query(ctx, `
		SELECT classification, COUNT(*)::int FROM reconciliation_items
		WHERE batch_id = $1::uuid GROUP BY classification
	`, batchID)
	if err != nil {
		return ReconReport{}, fmt.Errorf("reconciliation summary: %w", err)
	}
	for rows.Next() {
		var class string
		var count int
		if err := rows.Scan(&class, &count); err != nil {
			rows.Close()
			return ReconReport{}, err
		}
		rep.Summary[class] = count
		rep.ItemsTotal += count
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return ReconReport{}, err
	}

	rep.Examples = make(map[string][]ReconItem, len(AllReconClassifications()))
	for _, class := range AllReconClassifications() {
		items, err := s.reconExamples(ctx, batchID, class, examplesLimit)
		if err != nil {
			return ReconReport{}, err
		}
		rep.Examples[class] = items
	}
	return rep, nil
}

func (s *Store) reconExamples(ctx context.Context, batchID, classification string, limit int) ([]ReconItem, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT external_ref, internal_id::text, classification, amount_minor, currency::text, details::text
		FROM reconciliation_items
		WHERE batch_id = $1::uuid AND classification = $2
		ORDER BY id
		LIMIT $3
	`, batchID, classification, limit)
	if err != nil {
		return nil, fmt.Errorf("reconciliation examples: %w", err)
	}
	defer rows.Close()
	items := make([]ReconItem, 0)
	for rows.Next() {
		var it ReconItem
		var details string
		if err := rows.Scan(&it.ExternalRef, &it.InternalID, &it.Classification, &it.AmountMinor, &it.Currency, &details); err != nil {
			return nil, err
		}
		it.Currency = strings.TrimSpace(it.Currency)
		it.Details = json.RawMessage(details)
		items = append(items, it)
	}
	return items, rows.Err()
}
