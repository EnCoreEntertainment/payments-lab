package domain

import (
	"errors"
	"math"
	"testing"
)

func TestAccountCodesAndTypes(t *testing.T) {
	if got := MerchantPayableCode("abc"); got != "merchant_payable:abc" {
		t.Fatalf("MerchantPayableCode = %q", got)
	}
	if got := CustomerReceivableCode("abc"); got != "customer_receivable:abc" {
		t.Fatalf("CustomerReceivableCode = %q", got)
	}
	cases := map[string]string{
		AccountProviderClearing:      AccountTypeAsset,
		CustomerReceivableCode("m1"): AccountTypeAsset,
		AccountFeeRevenue:            AccountTypeRevenue,
		AccountMerchantPayable:       AccountTypeLiability,
		MerchantPayableCode("m1"):    AccountTypeLiability,
		"some_other_account":         AccountTypeLiability,
	}
	for code, want := range cases {
		if got := LedgerAccountType(code); got != want {
			t.Fatalf("LedgerAccountType(%q) = %q, want %q", code, got, want)
		}
	}
}

func TestValidateEntry(t *testing.T) {
	valid := Entry{AccountCode: AccountProviderClearing, Direction: DirectionDebit, Amount: 100, Currency: CurrencyRUB}
	if err := ValidateEntry(valid); err != nil {
		t.Fatalf("valid entry rejected: %v", err)
	}
	invalid := []Entry{
		{AccountCode: "", Direction: DirectionDebit, Amount: 1, Currency: CurrencyRUB},
		{AccountCode: "a", Direction: "sideways", Amount: 1, Currency: CurrencyRUB},
		{AccountCode: "a", Direction: DirectionDebit, Amount: 0, Currency: CurrencyRUB},
		{AccountCode: "a", Direction: DirectionCredit, Amount: -1, Currency: CurrencyRUB},
		{AccountCode: "a", Direction: DirectionDebit, Amount: 1, Currency: "RU"},
	}
	for i, e := range invalid {
		if err := ValidateEntry(e); !errors.Is(err, ErrInvalidEntry) {
			t.Fatalf("invalid entry %d error = %v, want ErrInvalidEntry", i, err)
		}
	}
}

func TestValidateJournal(t *testing.T) {
	good := Journal{
		PaymentID: "p1", Kind: JournalKindCapture, IdempotencyKey: "capture:p1",
		Entries: []Entry{
			{AccountCode: AccountProviderClearing, Direction: DirectionDebit, Amount: 100, Currency: CurrencyRUB},
			{AccountCode: "merchant_payable:m1", Direction: DirectionCredit, Amount: 100, Currency: CurrencyRUB},
		},
	}
	if err := ValidateJournal(good); err != nil {
		t.Fatalf("valid journal rejected: %v", err)
	}

	tests := []struct {
		name    string
		mutate  func(*Journal)
		wantErr error
	}{
		{name: "no payment id", mutate: func(j *Journal) { j.PaymentID = "" }, wantErr: ErrInvalidJournal},
		{name: "no kind", mutate: func(j *Journal) { j.Kind = "" }, wantErr: ErrInvalidJournal},
		{name: "no idempotency key", mutate: func(j *Journal) { j.IdempotencyKey = "" }, wantErr: ErrInvalidJournal},
		{name: "single entry", mutate: func(j *Journal) { j.Entries = j.Entries[:1] }, wantErr: ErrInvalidJournal},
		{name: "unbalanced", mutate: func(j *Journal) { j.Entries[1].Amount = 99 }, wantErr: ErrUnbalancedJournal},
		{name: "mixed currency", mutate: func(j *Journal) { j.Entries[1].Currency = CurrencyUSD }, wantErr: ErrInvalidJournal},
		{name: "invalid entry", mutate: func(j *Journal) { j.Entries[0].Amount = 0 }, wantErr: ErrInvalidEntry},
		{
			name: "overflow on debit side",
			mutate: func(j *Journal) {
				j.Entries = []Entry{
					{AccountCode: "a", Direction: DirectionDebit, Amount: math.MaxInt64, Currency: CurrencyRUB},
					{AccountCode: "b", Direction: DirectionDebit, Amount: math.MaxInt64, Currency: CurrencyRUB},
					{AccountCode: "c", Direction: DirectionCredit, Amount: 1, Currency: CurrencyRUB},
				}
			},
			wantErr: ErrAmountOverflow,
		},
		{
			name: "overflow on credit side",
			mutate: func(j *Journal) {
				j.Entries = []Entry{
					{AccountCode: "a", Direction: DirectionDebit, Amount: 1, Currency: CurrencyRUB},
					{AccountCode: "b", Direction: DirectionCredit, Amount: math.MaxInt64, Currency: CurrencyRUB},
					{AccountCode: "c", Direction: DirectionCredit, Amount: math.MaxInt64, Currency: CurrencyRUB},
				}
			},
			wantErr: ErrAmountOverflow,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			j := good
			j.Entries = append([]Entry(nil), good.Entries...)
			tc.mutate(&j)
			if err := ValidateJournal(j); !errors.Is(err, tc.wantErr) {
				t.Fatalf("ValidateJournal() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestBuildCaptureJournal(t *testing.T) {
	j, err := BuildCaptureJournal("p1", "m1", CurrencyRUB, 1000, 30, "capture:p1")
	if err != nil {
		t.Fatalf("BuildCaptureJournal: %v", err)
	}
	if len(j.Entries) != 4 {
		t.Fatalf("expected 4 entries, got %d", len(j.Entries))
	}
	want := []Entry{
		{AccountCode: AccountProviderClearing, Direction: DirectionDebit, Amount: 1000, Currency: CurrencyRUB},
		{AccountCode: "merchant_payable:m1", Direction: DirectionCredit, Amount: 1000, Currency: CurrencyRUB},
		{AccountCode: "merchant_payable:m1", Direction: DirectionDebit, Amount: 30, Currency: CurrencyRUB},
		{AccountCode: AccountFeeRevenue, Direction: DirectionCredit, Amount: 30, Currency: CurrencyRUB},
	}
	for i := range want {
		if j.Entries[i] != want[i] {
			t.Fatalf("entry %d = %+v, want %+v", i, j.Entries[i], want[i])
		}
	}
	if j.Kind != JournalKindCapture || j.IdempotencyKey != "capture:p1" || j.PaymentID != "p1" {
		t.Fatalf("unexpected journal metadata: %+v", j)
	}

	noFee, err := BuildCaptureJournal("p1", "m1", CurrencyUSD, 500, 0, "capture:p1")
	if err != nil {
		t.Fatalf("BuildCaptureJournal without fee: %v", err)
	}
	if len(noFee.Entries) != 2 {
		t.Fatalf("expected 2 entries without fee, got %d", len(noFee.Entries))
	}

	bad := []struct {
		amount, fee int64
		wantErr     error
	}{
		{amount: 0, fee: 0, wantErr: ErrInvalidAmount},
		{amount: -1, fee: 0, wantErr: ErrInvalidAmount},
		{amount: 100, fee: -1, wantErr: ErrInvalidAmount},
		{amount: 100, fee: 101, wantErr: ErrInvalidAmount},
	}
	for _, tc := range bad {
		if _, err := BuildCaptureJournal("p1", "m1", CurrencyRUB, tc.amount, tc.fee, "capture:p1"); !errors.Is(err, tc.wantErr) {
			t.Fatalf("BuildCaptureJournal(%d,%d) error = %v, want %v", tc.amount, tc.fee, err, tc.wantErr)
		}
	}
	if _, err := BuildCaptureJournal("p1", "", CurrencyRUB, 100, 0, "capture:p1"); !errors.Is(err, ErrInvalidJournal) {
		t.Fatalf("empty merchant account error = %v, want ErrInvalidJournal", err)
	}
}

func TestBuildRefundJournal(t *testing.T) {
	j, err := BuildRefundJournal("p1", "m1", CurrencyRUB, 400, "refund:r1")
	if err != nil {
		t.Fatalf("BuildRefundJournal: %v", err)
	}
	if len(j.Entries) != 2 || j.Kind != JournalKindRefund {
		t.Fatalf("unexpected refund journal: %+v", j)
	}
	if j.Entries[0] != (Entry{AccountCode: "merchant_payable:m1", Direction: DirectionDebit, Amount: 400, Currency: CurrencyRUB}) {
		t.Fatalf("unexpected debit entry: %+v", j.Entries[0])
	}
	if j.Entries[1] != (Entry{AccountCode: AccountProviderClearing, Direction: DirectionCredit, Amount: 400, Currency: CurrencyRUB}) {
		t.Fatalf("unexpected credit entry: %+v", j.Entries[1])
	}
	for _, amount := range []int64{0, -10} {
		if _, err := BuildRefundJournal("p1", "m1", CurrencyRUB, amount, "k"); !errors.Is(err, ErrInvalidAmount) {
			t.Fatalf("amount %d error = %v, want ErrInvalidAmount", amount, err)
		}
	}
	if _, err := BuildRefundJournal("p1", "", CurrencyRUB, 10, "k"); !errors.Is(err, ErrInvalidJournal) {
		t.Fatalf("empty merchant account error = %v, want ErrInvalidJournal", err)
	}
}
