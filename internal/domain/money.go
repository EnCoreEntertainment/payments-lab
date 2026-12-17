package domain

import (
	"fmt"
	"math"
)

// Money is always represented as int64 minor units (cents, kopecks, ...).
// Floating-point amounts are never used.

const (
	CurrencyRUB = "RUB"
	CurrencyUSD = "USD"
	CurrencyEUR = "EUR"

	// feeBPSDenominator is the denominator for basis points (1 bps = 0.01%).
	feeBPSDenominator = 10000
	// feeRoundingBias implements half-up rounding for non-negative values.
	feeRoundingBias = feeBPSDenominator / 2
)

// IsAllowedCurrency reports whether currency is present in the whitelist.
func IsAllowedCurrency(currency string, allowed []string) bool {
	for _, c := range allowed {
		if c == currency {
			return true
		}
	}
	return false
}

// ValidateCurrency checks that currency is a 3-letter code from the whitelist.
func ValidateCurrency(currency string, allowed []string) error {
	if len(currency) != 3 || !IsAllowedCurrency(currency, allowed) {
		return fmt.Errorf("%w: currency %q is not allowed", ErrInvalidCurrency, currency)
	}
	return nil
}

// ValidateAmount checks that amount is positive and does not exceed max.
// A non-positive max disables the upper bound.
func ValidateAmount(amount, max int64) error {
	if amount <= 0 {
		return fmt.Errorf("%w: amount must be positive", ErrInvalidAmount)
	}
	if max > 0 && amount > max {
		return fmt.Errorf("%w: amount %d exceeds maximum %d", ErrInvalidAmount, amount, max)
	}
	return nil
}

// CalcFee returns the fee in minor units for amount at bps basis points,
// rounded half-up: (amount*bps + 5000) / 10000. Overflow is detected.
func CalcFee(amount, bps int64) (int64, error) {
	if amount < 0 {
		return 0, fmt.Errorf("%w: amount must not be negative", ErrInvalidAmount)
	}
	if bps < 0 || bps > feeBPSDenominator {
		return 0, fmt.Errorf("%w: fee bps %d out of range", ErrValidation, bps)
	}
	if amount == 0 || bps == 0 {
		return 0, nil
	}
	if amount > (math.MaxInt64-feeRoundingBias)/bps {
		return 0, fmt.Errorf("%w: fee calculation overflows int64", ErrAmountOverflow)
	}
	fee := (amount*bps + feeRoundingBias) / feeBPSDenominator
	if fee > amount {
		return 0, fmt.Errorf("%w: fee %d exceeds amount %d", ErrValidation, fee, amount)
	}
	return fee, nil
}

// AddInt64 adds two non-negative amounts and reports int64 overflow.
func AddInt64(a, b int64) (int64, error) {
	if a < 0 || b < 0 {
		return 0, fmt.Errorf("%w: negative operand", ErrInvalidAmount)
	}
	if a > math.MaxInt64-b {
		return 0, fmt.Errorf("%w: addition overflows int64", ErrAmountOverflow)
	}
	return a + b, nil
}
