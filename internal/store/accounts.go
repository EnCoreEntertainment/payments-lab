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

// Account is a merchant or customer party account.
type Account struct {
	ID        string    `json:"id"`
	OwnerType string    `json:"owner_type"`
	OwnerID   string    `json:"owner_id"`
	Kind      string    `json:"kind"`
	Currency  string    `json:"currency"`
	CreatedAt time.Time `json:"created_at"`
}

// AccountWithBalance is returned by GET /v1/accounts/{id}.
type AccountWithBalance struct {
	Account
	BalanceMinor int64 `json:"balance_minor"`
}

// CreateAccount inserts a new merchant/customer account.
func (s *Store) CreateAccount(ctx context.Context, ownerType, ownerID, kind, currency string) (Account, error) {
	id := uuid.NewString()
	if ownerID == "" {
		ownerID = id
	}
	if kind == "" {
		kind = "standard"
	}
	acc := Account{ID: id, OwnerType: ownerType, OwnerID: ownerID, Kind: kind, Currency: currency}
	err := s.pool.QueryRow(ctx, `
		INSERT INTO accounts (id, owner_type, owner_id, kind, currency)
		VALUES ($1::uuid, $2, $3, $4, $5)
		RETURNING created_at
	`, id, ownerType, ownerID, kind, currency).Scan(&acc.CreatedAt)
	if err != nil {
		return Account{}, fmt.Errorf("insert account: %w", err)
	}
	return acc, nil
}

// GetAccount loads an account by id.
func (s *Store) GetAccount(ctx context.Context, id string) (Account, error) {
	return getAccount(ctx, s.pool, id)
}

func getAccount(ctx context.Context, db DBTX, id string) (Account, error) {
	var acc Account
	err := db.QueryRow(ctx, `
		SELECT id::text, owner_type, owner_id, kind, currency, created_at
		FROM accounts WHERE id = $1::uuid
	`, id).Scan(&acc.ID, &acc.OwnerType, &acc.OwnerID, &acc.Kind, &acc.Currency, &acc.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, fmt.Errorf("%w: %s", ErrAccountNotFound, id)
	}
	if err != nil {
		return Account{}, fmt.Errorf("select account: %w", err)
	}
	return acc, nil
}

// GetAccountBalance loads the account and computes its ledger balance:
// merchant: credit - debit on merchant_payable:{id};
// customer: debit - credit on customer_receivable:{id}.
func (s *Store) GetAccountBalance(ctx context.Context, id string) (AccountWithBalance, error) {
	acc, err := getAccount(ctx, s.pool, id)
	if err != nil {
		return AccountWithBalance{}, err
	}
	balance, err := accountBalance(ctx, s.pool, acc)
	if err != nil {
		return AccountWithBalance{}, err
	}
	return AccountWithBalance{Account: acc, BalanceMinor: balance}, nil
}

func accountBalance(ctx context.Context, db DBTX, acc Account) (int64, error) {
	var code string
	var sign string
	switch acc.OwnerType {
	case "merchant":
		code = domain.MerchantPayableCode(acc.ID)
		sign = "CASE je.direction WHEN 'credit' THEN je.amount_minor ELSE -je.amount_minor END"
	case "customer":
		code = domain.CustomerReceivableCode(acc.ID)
		sign = "CASE je.direction WHEN 'debit' THEN je.amount_minor ELSE -je.amount_minor END"
	default:
		return 0, fmt.Errorf("%w: unsupported owner_type %q", domain.ErrValidation, acc.OwnerType)
	}
	query := fmt.Sprintf(`
		SELECT COALESCE(SUM(%s), 0)::bigint
		FROM journal_entries je
		JOIN ledger_accounts la ON la.id = je.account_id
		WHERE la.code = $1 AND la.currency::text = $2
	`, sign)
	var balance int64
	if err := db.QueryRow(ctx, query, code, strings.TrimSpace(acc.Currency)).Scan(&balance); err != nil {
		return 0, fmt.Errorf("compute account balance: %w", err)
	}
	return balance, nil
}

func validatePartyAccountTx(ctx context.Context, tx pgx.Tx, id, wantType, currency string) error {
	var ownerType, cur string
	err := tx.QueryRow(ctx, `SELECT owner_type, currency::text FROM accounts WHERE id = $1::uuid`, id).
		Scan(&ownerType, &cur)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: %s", ErrAccountNotFound, id)
	}
	if err != nil {
		return fmt.Errorf("select account: %w", err)
	}
	if ownerType != wantType {
		return fmt.Errorf("%w: account %s has owner_type %s, want %s", domain.ErrValidation, id, ownerType, wantType)
	}
	if strings.TrimSpace(cur) != currency {
		return fmt.Errorf("%w: account %s currency %s does not match payment currency %s", domain.ErrValidation, id, strings.TrimSpace(cur), currency)
	}
	return nil
}
