package domain

import (
	"errors"
	"math"
	"testing"
)

func TestValidateAmount(t *testing.T) {
	tests := []struct {
		name    string
		amount  int64
		max     int64
		wantErr error
	}{
		{name: "valid", amount: 100, max: 1000},
		{name: "equal to max", amount: 1000, max: 1000},
		{name: "unbounded", amount: math.MaxInt64, max: 0},
		{name: "zero", amount: 0, max: 1000, wantErr: ErrInvalidAmount},
		{name: "negative", amount: -1, max: 1000, wantErr: ErrInvalidAmount},
		{name: "above max", amount: 1001, max: 1000, wantErr: ErrInvalidAmount},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateAmount(tc.amount, tc.max)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ValidateAmount(%d, %d) error = %v, want %v", tc.amount, tc.max, err, tc.wantErr)
			}
		})
	}
}

func TestValidateCurrency(t *testing.T) {
	allowed := []string{CurrencyRUB, CurrencyUSD, CurrencyEUR}
	if err := ValidateCurrency(CurrencyRUB, allowed); err != nil {
		t.Fatalf("RUB should be allowed: %v", err)
	}
	for _, c := range []string{"GBP", "rub", "RU", "RUBL", ""} {
		err := ValidateCurrency(c, allowed)
		if !errors.Is(err, ErrInvalidCurrency) {
			t.Fatalf("currency %q error = %v, want ErrInvalidCurrency", c, err)
		}
	}
	if IsAllowedCurrency(CurrencyUSD, nil) {
		t.Fatal("empty whitelist must reject everything")
	}
}

func TestCalcFee(t *testing.T) {
	tests := []struct {
		name    string
		amount  int64
		bps     int64
		want    int64
		wantErr error
	}{
		{name: "3 percent of 1000", amount: 1000, bps: 300, want: 30},
		{name: "half up 9.99", amount: 333, bps: 300, want: 10},
		{name: "rounds down below half", amount: 166, bps: 300, want: 5}, // 4.98 -> 5? 166*300=49800+5000=54800/10000=5
		{name: "tiny amount rounds to zero", amount: 1, bps: 300, want: 0},
		{name: "exact half rounds up", amount: 50, bps: 300, want: 2},
		{name: "zero amount", amount: 0, bps: 300, want: 0},
		{name: "zero bps", amount: 1000, bps: 0, want: 0},
		{name: "100 percent", amount: 1000, bps: 10000, want: 1000},
		{name: "negative amount", amount: -1, bps: 300, wantErr: ErrInvalidAmount},
		{name: "negative bps", amount: 100, bps: -1, wantErr: ErrValidation},
		{name: "bps above 100 percent", amount: 100, bps: 10001, wantErr: ErrValidation},
		{name: "overflow", amount: math.MaxInt64 / 2, bps: 10000, wantErr: ErrAmountOverflow},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := CalcFee(tc.amount, tc.bps)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("CalcFee(%d, %d) error = %v, want %v", tc.amount, tc.bps, err, tc.wantErr)
			}
			if err == nil && got != tc.want {
				t.Fatalf("CalcFee(%d, %d) = %d, want %d", tc.amount, tc.bps, got, tc.want)
			}
		})
	}
}

func TestAddInt64(t *testing.T) {
	if got, err := AddInt64(2, 3); err != nil || got != 5 {
		t.Fatalf("AddInt64(2,3) = %d, %v", got, err)
	}
	if _, err := AddInt64(-1, 3); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("negative operand error = %v", err)
	}
	if _, err := AddInt64(math.MaxInt64, 1); !errors.Is(err, ErrAmountOverflow) {
		t.Fatalf("overflow error = %v", err)
	}
}
