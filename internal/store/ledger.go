package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"payments-lab/internal/domain"
)

// LedgerAccount is an account in the double-entry ledger (chart of accounts).
type LedgerAccount struct {
	ID        string    `json:"id"`
	Code      string    `json:"code"`
	Currency  string    `json:"currency"`
	Type      string    `json:"type"`
	CreatedAt time.Time `json:"created_at"`
}

// LedgerEntryView is a journal entry with its account code, ready for JSON.
type LedgerEntryView struct {
	ID          int64     `json:"id"`
	JournalID   string    `json:"journal_id"`
	AccountID   string    `json:"account_id"`
	AccountCode string    `json:"account_code"`
	Direction   string    `json:"direction"`
	AmountMinor int64     `json:"amount_minor"`
	Currency    string    `json:"currency"`
	CreatedAt   time.Time `json:"created_at"`
}

// JournalView is a journal transaction with its entries.
type JournalView struct {
	ID             string            `json:"id"`
	PaymentID      string            `json:"payment_id"`
	Kind           string            `json:"kind"`
	IdempotencyKey string            `json:"idempotency_key"`
	CreatedAt      time.Time         `json:"created_at"`
	Entries        []LedgerEntryView `json:"entries"`
}

// CurrencyBalance is the trial balance of one currency.
type CurrencyBalance struct {
	Currency        string `json:"currency"`
	DebitMinor      int64  `json:"debit_minor"`
	CreditMinor     int64  `json:"credit_minor"`
	DifferenceMinor int64  `json:"difference_minor"`
}

// TrialBalance is the debit/credit control report.
type TrialBalance struct {
	TotalDebitMinor  int64             `json:"total_debit_minor"`
	TotalCreditMinor int64             `json:"total_credit_minor"`
	DifferenceMinor  int64             `json:"difference_minor"`
	Balanced         bool              `json:"balanced"`
	Currencies       []CurrencyBalance `json:"currencies"`
}

// AccountEntriesResult is returned by GET /v1/ledger/accounts/{id}/entries.
type AccountEntriesResult struct {
	Account          LedgerAccount     `json:"account"`
	TotalDebitMinor  int64             `json:"total_debit_minor"`
	TotalCreditMinor int64             `json:"total_credit_minor"`
	Limit            int               `json:"limit"`
	Offset           int               `json:"offset"`
	Entries          []LedgerEntryView `json:"entries"`
}

func ensureLedgerAccountTx(ctx context.Context, tx pgx.Tx, code, currency string) (string, error) {
	id := uuid.NewString()
	_, err := tx.Exec(ctx, `
		INSERT INTO ledger_accounts (id, code, currency, type)
		VALUES ($1::uuid, $2, $3, $4)
		ON CONFLICT (code, currency) DO NOTHING
	`, id, code, currency, domain.LedgerAccountType(code))
	if err != nil {
		return "", fmt.Errorf("ensure ledger account %s/%s: %w", code, currency, err)
	}
	var accountID string
	if err := tx.QueryRow(ctx, `
		SELECT id::text FROM ledger_accounts WHERE code = $1 AND currency::text = $2
	`, code, currency).Scan(&accountID); err != nil {
		return "", fmt.Errorf("select ledger account %s/%s: %w", code, currency, err)
	}
	return accountID, nil
}

// insertJournalTx validates and appends a balanced journal inside a transaction.
func insertJournalTx(ctx context.Context, tx pgx.Tx, j domain.Journal) error {
	if err := domain.ValidateJournal(j); err != nil {
		return err
	}
	journalID := uuid.NewString()
	if _, err := tx.Exec(ctx, `
		INSERT INTO journal_transactions (id, payment_id, kind, idempotency_key)
		VALUES ($1::uuid, $2::uuid, $3, $4)
	`, journalID, j.PaymentID, j.Kind, j.IdempotencyKey); err != nil {
		return fmt.Errorf("insert journal transaction: %w", err)
	}
	for _, e := range j.Entries {
		accountID, err := ensureLedgerAccountTx(ctx, tx, e.AccountCode, e.Currency)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO journal_entries (journal_id, account_id, direction, amount_minor, currency, payment_id, idempotency_key)
			VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6::uuid, $7)
		`, journalID, accountID, e.Direction, e.Amount, e.Currency, j.PaymentID, j.IdempotencyKey); err != nil {
			return fmt.Errorf("insert journal entry: %w", err)
		}
	}
	return nil
}

// PaymentLedger returns all journals (with entries) of a payment.
func (s *Store) PaymentLedger(ctx context.Context, paymentID string) ([]JournalView, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id::text, payment_id::text, kind, idempotency_key, created_at
		FROM journal_transactions
		WHERE payment_id = $1::uuid
		ORDER BY created_at, id
	`, paymentID)
	if err != nil {
		return nil, fmt.Errorf("select journals: %w", err)
	}
	journals := make([]JournalView, 0)
	for rows.Next() {
		var j JournalView
		if err := rows.Scan(&j.ID, &j.PaymentID, &j.Kind, &j.IdempotencyKey, &j.CreatedAt); err != nil {
			rows.Close()
			return nil, err
		}
		j.Entries = make([]LedgerEntryView, 0)
		journals = append(journals, j)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range journals {
		entries, err := s.journalEntries(ctx, journals[i].ID)
		if err != nil {
			return nil, err
		}
		journals[i].Entries = entries
	}
	return journals, nil
}

func (s *Store) journalEntries(ctx context.Context, journalID string) ([]LedgerEntryView, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT je.id, je.journal_id::text, je.account_id::text, la.code, je.direction,
		       je.amount_minor, je.currency::text, je.created_at
		FROM journal_entries je
		JOIN ledger_accounts la ON la.id = je.account_id
		WHERE je.journal_id = $1::uuid
		ORDER BY je.id
	`, journalID)
	if err != nil {
		return nil, fmt.Errorf("select journal entries: %w", err)
	}
	defer rows.Close()
	entries := make([]LedgerEntryView, 0)
	for rows.Next() {
		var e LedgerEntryView
		if err := rows.Scan(&e.ID, &e.JournalID, &e.AccountID, &e.AccountCode, &e.Direction,
			&e.AmountMinor, &e.Currency, &e.CreatedAt); err != nil {
			return nil, err
		}
		e.Currency = strings.TrimSpace(e.Currency)
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// TrialBalance computes total debit and credit per currency over the ledger.
func (s *Store) TrialBalance(ctx context.Context) (TrialBalance, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT la.currency::text,
		       COALESCE(SUM(CASE WHEN je.direction = 'debit' THEN je.amount_minor ELSE 0 END), 0)::bigint,
		       COALESCE(SUM(CASE WHEN je.direction = 'credit' THEN je.amount_minor ELSE 0 END), 0)::bigint
		FROM ledger_accounts la
		LEFT JOIN journal_entries je ON je.account_id = la.id
		GROUP BY la.currency
		ORDER BY la.currency
	`)
	if err != nil {
		return TrialBalance{}, fmt.Errorf("trial balance query: %w", err)
	}
	defer rows.Close()
	tb := TrialBalance{Balanced: true, Currencies: make([]CurrencyBalance, 0)}
	for rows.Next() {
		var c CurrencyBalance
		if err := rows.Scan(&c.Currency, &c.DebitMinor, &c.CreditMinor); err != nil {
			return TrialBalance{}, err
		}
		c.Currency = strings.TrimSpace(c.Currency)
		c.DifferenceMinor = c.DebitMinor - c.CreditMinor
		if c.DifferenceMinor != 0 {
			tb.Balanced = false
		}
		tb.TotalDebitMinor += c.DebitMinor
		tb.TotalCreditMinor += c.CreditMinor
		tb.Currencies = append(tb.Currencies, c)
	}
	if err := rows.Err(); err != nil {
		return TrialBalance{}, err
	}
	tb.DifferenceMinor = tb.TotalDebitMinor - tb.TotalCreditMinor
	if tb.DifferenceMinor != 0 {
		tb.Balanced = false
	}
	return tb, nil
}

// AccountEntries lists ledger entries of a ledger account with pagination.
func (s *Store) AccountEntries(ctx context.Context, ledgerAccountID string, limit, offset int) (AccountEntriesResult, error) {
	var acc LedgerAccount
	err := s.pool.QueryRow(ctx, `
		SELECT id::text, code, currency::text, type, created_at
		FROM ledger_accounts WHERE id = $1::uuid
	`, ledgerAccountID).Scan(&acc.ID, &acc.Code, &acc.Currency, &acc.Type, &acc.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return AccountEntriesResult{}, fmt.Errorf("%w: ledger account %s", ErrNotFound, ledgerAccountID)
	}
	if err != nil {
		return AccountEntriesResult{}, fmt.Errorf("select ledger account: %w", err)
	}
	acc.Currency = strings.TrimSpace(acc.Currency)

	var res AccountEntriesResult
	res.Account = acc
	res.Limit = limit
	res.Offset = offset
	if err := s.pool.QueryRow(ctx, `
		SELECT
			COALESCE(SUM(CASE WHEN direction = 'debit' THEN amount_minor ELSE 0 END), 0)::bigint,
			COALESCE(SUM(CASE WHEN direction = 'credit' THEN amount_minor ELSE 0 END), 0)::bigint
		FROM journal_entries WHERE account_id = $1::uuid
	`, acc.ID).Scan(&res.TotalDebitMinor, &res.TotalCreditMinor); err != nil {
		return AccountEntriesResult{}, fmt.Errorf("account totals: %w", err)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT je.id, je.journal_id::text, je.account_id::text, la.code, je.direction,
		       je.amount_minor, je.currency::text, je.created_at
		FROM journal_entries je
		JOIN ledger_accounts la ON la.id = je.account_id
		WHERE je.account_id = $1::uuid
		ORDER BY je.id DESC
		LIMIT $2 OFFSET $3
	`, acc.ID, limit, offset)
	if err != nil {
		return AccountEntriesResult{}, fmt.Errorf("select account entries: %w", err)
	}
	defer rows.Close()
	res.Entries = make([]LedgerEntryView, 0)
	for rows.Next() {
		var e LedgerEntryView
		if err := rows.Scan(&e.ID, &e.JournalID, &e.AccountID, &e.AccountCode, &e.Direction,
			&e.AmountMinor, &e.Currency, &e.CreatedAt); err != nil {
			return AccountEntriesResult{}, err
		}
		e.Currency = strings.TrimSpace(e.Currency)
		res.Entries = append(res.Entries, e)
	}
	return res, rows.Err()
}
