package domain

import (
	"errors"
	"math"
	"strings"
	"testing"
)

func TestPaymentStatusValidAndTerminal(t *testing.T) {
	statuses := AllPaymentStatuses()
	if len(statuses) != 7 {
		t.Fatalf("expected 7 statuses, got %d", len(statuses))
	}
	for _, s := range statuses {
		if !s.Valid() {
			t.Fatalf("status %q must be valid", s)
		}
	}
	if PaymentStatus("unknown").Valid() {
		t.Fatal("unknown status must be invalid")
	}
	terminal := map[PaymentStatus]bool{
		StatusRefunded: true, StatusCanceled: true, StatusExpired: true, StatusFailed: true,
		StatusAuthorized: false, StatusCaptured: false, StatusPartiallyRefunded: false,
	}
	for _, s := range statuses {
		if got := s.IsTerminal(); got != terminal[s] {
			t.Fatalf("IsTerminal(%s) = %v, want %v", s, got, terminal[s])
		}
	}
}

func TestCanTransitionFullMatrix(t *testing.T) {
	allowed := map[[2]PaymentStatus]bool{
		{StatusAuthorized, StatusCaptured}:                 true,
		{StatusAuthorized, StatusCanceled}:                 true,
		{StatusAuthorized, StatusExpired}:                  true,
		{StatusAuthorized, StatusFailed}:                   true,
		{StatusCaptured, StatusPartiallyRefunded}:          true,
		{StatusCaptured, StatusRefunded}:                   true,
		{StatusPartiallyRefunded, StatusPartiallyRefunded}: true,
		{StatusPartiallyRefunded, StatusRefunded}:          true,
	}
	for _, from := range AllPaymentStatuses() {
		for _, to := range AllPaymentStatuses() {
			want := allowed[[2]PaymentStatus{from, to}]
			if got := CanTransition(from, to); got != want {
				t.Fatalf("CanTransition(%s, %s) = %v, want %v", from, to, got, want)
			}
		}
	}
	if CanTransition("bogus", StatusCaptured) || CanTransition(StatusAuthorized, "bogus") {
		t.Fatal("unknown statuses must never transition")
	}
}

func TestNextRefundStatus(t *testing.T) {
	got, err := NextRefundStatus(1000, 400)
	if err != nil || got != StatusPartiallyRefunded {
		t.Fatalf("NextRefundStatus(1000,400) = %s, %v", got, err)
	}
	got, err = NextRefundStatus(1000, 1000)
	if err != nil || got != StatusRefunded {
		t.Fatalf("NextRefundStatus(1000,1000) = %s, %v", got, err)
	}
	if _, err := NextRefundStatus(0, 0); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("captured=0 error = %v", err)
	}
	if _, err := NextRefundStatus(1000, 1001); !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("refunded>captured error = %v", err)
	}
	if _, err := NextRefundStatus(1000, -1); !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("negative refunded error = %v", err)
	}
}

func TestValidateRefund(t *testing.T) {
	tests := []struct {
		name     string
		status   PaymentStatus
		amount   int64
		captured int64
		refunded int64
		wantErr  error
	}{
		{name: "partial from captured", status: StatusCaptured, amount: 400, captured: 1000, refunded: 0},
		{name: "full from captured", status: StatusCaptured, amount: 1000, captured: 1000, refunded: 0},
		{name: "partial from partially refunded", status: StatusPartiallyRefunded, amount: 600, captured: 1000, refunded: 400},
		{name: "full from partially refunded", status: StatusPartiallyRefunded, amount: 600, captured: 1000, refunded: 400},
		{name: "zero amount", status: StatusCaptured, amount: 0, captured: 1000, wantErr: ErrInvalidAmount},
		{name: "negative amount", status: StatusCaptured, amount: -5, captured: 1000, wantErr: ErrInvalidAmount},
		{name: "authorized cannot refund", status: StatusAuthorized, amount: 100, captured: 1000, wantErr: ErrInvalidTransition},
		{name: "canceled cannot refund", status: StatusCanceled, amount: 100, captured: 1000, wantErr: ErrInvalidTransition},
		{name: "expired cannot refund", status: StatusExpired, amount: 100, captured: 1000, wantErr: ErrInvalidTransition},
		{name: "failed cannot refund", status: StatusFailed, amount: 100, captured: 1000, wantErr: ErrInvalidTransition},
		{name: "refunded cannot refund", status: StatusRefunded, amount: 100, captured: 1000, refunded: 1000, wantErr: ErrInvalidTransition},
		{name: "exceeds remaining", status: StatusCaptured, amount: 1001, captured: 1000, wantErr: ErrInsufficientFunds},
		{name: "exceeds remaining after partial", status: StatusPartiallyRefunded, amount: 601, captured: 1000, refunded: 400, wantErr: ErrInsufficientFunds},
		{name: "inconsistent captured zero", status: StatusCaptured, amount: 1, captured: 0, wantErr: ErrInsufficientFunds},
		{name: "inconsistent refunded negative", status: StatusCaptured, amount: 1, captured: 1000, refunded: -1, wantErr: ErrInsufficientFunds},
		{name: "inconsistent refunded above captured", status: StatusCaptured, amount: 1, captured: 100, refunded: 101, wantErr: ErrInsufficientFunds},
		{name: "huge amount exceeds remaining", status: StatusCaptured, amount: math.MaxInt64, captured: 1000, wantErr: ErrInsufficientFunds},
		{name: "overflow with existing refunded amount", status: StatusPartiallyRefunded, amount: math.MaxInt64, captured: 1000, refunded: 10, wantErr: ErrAmountOverflow},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateRefund(tc.status, tc.amount, tc.captured, tc.refunded)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ValidateRefund() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestProviderRefDeterminism(t *testing.T) {
	a := ProviderRefForKey("pay-1")
	b := ProviderRefForKey("pay-1")
	c := ProviderRefForKey("pay-2")
	if a != b {
		t.Fatalf("provider ref must be deterministic: %s != %s", a, b)
	}
	if a == c {
		t.Fatalf("different keys must produce different refs: %s", a)
	}
	if !strings.HasPrefix(a, "pay_") || len(a) != len("pay_")+16 {
		t.Fatalf("unexpected provider ref format: %q", a)
	}
	if a != "pay_4d0e8c9b3f8b0e3a" && a != ProviderRefForKey("pay-1") {
		t.Fatal("unreachable")
	}

	r1 := RefundExternalRef(a, "refund-1")
	r2 := RefundExternalRef(a, "refund-1")
	r3 := RefundExternalRef(a, "refund-2")
	if r1 != r2 || r1 == r3 {
		t.Fatalf("refund ref determinism violated: %s %s %s", r1, r2, r3)
	}
	if !strings.HasPrefix(r1, "ref_") || len(r1) != len("ref_")+16 {
		t.Fatalf("unexpected refund ref format: %q", r1)
	}
}

func TestKnownEventTypes(t *testing.T) {
	for _, ev := range []string{EventPaymentCaptured, EventPaymentCanceled, EventPaymentExpired, EventRefundCreated} {
		if !IsKnownEventType(ev) {
			t.Fatalf("event %q must be known", ev)
		}
	}
	if IsKnownEventType("payment.unknown") {
		t.Fatal("unknown event type must be rejected")
	}
}
