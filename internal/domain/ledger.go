package domain

import (
	"fmt"
	"strings"
)

// Ledger chart of accounts codes.
const (
	AccountProviderClearing   = "provider_clearing"
	AccountFeeRevenue         = "fee_revenue"
	AccountMerchantPayable    = "merchant_payable"
	AccountCustomerReceivable = "customer_receivable"
)

// Ledger account types.
const (
	AccountTypeAsset     = "asset"
	AccountTypeLiability = "liability"
	AccountTypeRevenue   = "revenue"
)

// Journal entry directions.
const (
	DirectionDebit  = "debit"
	DirectionCredit = "credit"
)

// Journal kinds.
const (
	JournalKindCapture = "capture"
	JournalKindRefund  = "refund"
)

// MerchantPayableCode returns the ledger account code for a merchant account.
func MerchantPayableCode(accountID string) string {
	return AccountMerchantPayable + ":" + accountID
}

// CustomerReceivableCode returns the ledger account code for a customer account.
func CustomerReceivableCode(accountID string) string {
	return AccountCustomerReceivable + ":" + accountID
}

// LedgerAccountType maps a ledger account code to its accounting type.
func LedgerAccountType(code string) string {
	switch {
	case code == AccountProviderClearing || strings.HasPrefix(code, AccountCustomerReceivable+":"):
		return AccountTypeAsset
	case code == AccountFeeRevenue:
		return AccountTypeRevenue
	default:
		return AccountTypeLiability
	}
}

// Entry is a single debit or credit line of a journal.
type Entry struct {
	AccountCode string
	Direction   string
	Amount      int64
	Currency    string
}

// Journal is one business operation with balanced entries.
type Journal struct {
	PaymentID      string
	Kind           string
	IdempotencyKey string
	Entries        []Entry
}

// ValidateEntry checks an individual ledger entry.
func ValidateEntry(e Entry) error {
	if e.AccountCode == "" {
		return fmt.Errorf("%w: empty account code", ErrInvalidEntry)
	}
	if e.Direction != DirectionDebit && e.Direction != DirectionCredit {
		return fmt.Errorf("%w: unknown direction %q", ErrInvalidEntry, e.Direction)
	}
	if e.Amount <= 0 {
		return fmt.Errorf("%w: amount must be positive", ErrInvalidEntry)
	}
	if len(e.Currency) != 3 {
		return fmt.Errorf("%w: invalid currency %q", ErrInvalidEntry, e.Currency)
	}
	return nil
}

// ValidateJournal verifies that a journal is non-empty, all entries are valid,
// share one currency and that total debit equals total credit.
func ValidateJournal(j Journal) error {
	if j.PaymentID == "" || j.Kind == "" || j.IdempotencyKey == "" {
		return fmt.Errorf("%w: payment_id, kind and idempotency_key are required", ErrInvalidJournal)
	}
	if len(j.Entries) < 2 {
		return fmt.Errorf("%w: journal needs at least two entries", ErrInvalidJournal)
	}
	var debit, credit int64
	var currency string
	for i, e := range j.Entries {
		if err := ValidateEntry(e); err != nil {
			return fmt.Errorf("entry %d: %w", i, err)
		}
		if currency == "" {
			currency = e.Currency
		} else if e.Currency != currency {
			return fmt.Errorf("%w: mixed currencies %s and %s", ErrInvalidJournal, currency, e.Currency)
		}
		var err error
		switch e.Direction {
		case DirectionDebit:
			debit, err = AddInt64(debit, e.Amount)
		case DirectionCredit:
			credit, err = AddInt64(credit, e.Amount)
		}
		if err != nil {
			return err
		}
	}
	if debit != credit {
		return fmt.Errorf("%w: debit %d != credit %d", ErrUnbalancedJournal, debit, credit)
	}
	return nil
}

// BuildCaptureJournal builds the balanced capture journal for a payment and
// the merchant party account (merchant_payable:{merchantAccountID}):
//
//	Dr provider_clearing amount / Cr merchant_payable amount
//	Dr merchant_payable fee    / Cr fee_revenue fee (only when fee > 0)
func BuildCaptureJournal(paymentID, merchantAccountID, currency string, amount, fee int64, idempotencyKey string) (Journal, error) {
	if amount <= 0 {
		return Journal{}, fmt.Errorf("%w: capture amount must be positive", ErrInvalidAmount)
	}
	if fee < 0 || fee > amount {
		return Journal{}, fmt.Errorf("%w: fee %d out of range [0, %d]", ErrInvalidAmount, fee, amount)
	}
	if merchantAccountID == "" {
		return Journal{}, fmt.Errorf("%w: merchant account id is required", ErrInvalidJournal)
	}
	entries := []Entry{
		{AccountCode: AccountProviderClearing, Direction: DirectionDebit, Amount: amount, Currency: currency},
		{AccountCode: MerchantPayableCode(merchantAccountID), Direction: DirectionCredit, Amount: amount, Currency: currency},
	}
	if fee > 0 {
		entries = append(entries,
			Entry{AccountCode: MerchantPayableCode(merchantAccountID), Direction: DirectionDebit, Amount: fee, Currency: currency},
			Entry{AccountCode: AccountFeeRevenue, Direction: DirectionCredit, Amount: fee, Currency: currency},
		)
	}
	j := Journal{PaymentID: paymentID, Kind: JournalKindCapture, IdempotencyKey: idempotencyKey, Entries: entries}
	if err := ValidateJournal(j); err != nil {
		return Journal{}, err
	}
	return j, nil
}

// BuildRefundJournal builds the balanced refund journal:
//
//	Dr merchant_payable:{merchantAccountID} amount / Cr provider_clearing amount
//
// Fees are not refunded.
func BuildRefundJournal(paymentID, merchantAccountID, currency string, amount int64, idempotencyKey string) (Journal, error) {
	if amount <= 0 {
		return Journal{}, fmt.Errorf("%w: refund amount must be positive", ErrInvalidAmount)
	}
	if merchantAccountID == "" {
		return Journal{}, fmt.Errorf("%w: merchant account id is required", ErrInvalidJournal)
	}
	j := Journal{
		PaymentID:      paymentID,
		Kind:           JournalKindRefund,
		IdempotencyKey: idempotencyKey,
		Entries: []Entry{
			{AccountCode: MerchantPayableCode(merchantAccountID), Direction: DirectionDebit, Amount: amount, Currency: currency},
			{AccountCode: AccountProviderClearing, Direction: DirectionCredit, Amount: amount, Currency: currency},
		},
	}
	if err := ValidateJournal(j); err != nil {
		return Journal{}, err
	}
	return j, nil
}
