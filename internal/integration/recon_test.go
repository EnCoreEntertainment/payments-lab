package integration

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func setupReconFixtures(t *testing.T, env *testEnv) (merchant, customer string) {
	t.Helper()
	merchant = env.createAccount("merchant", "RUB")
	customer = env.createAccount("customer", "RUB")

	capture := func(key string, amount int64) string {
		id := env.mustCreatePayment(key, merchant, customer, amount, "RUB")
		if resp := env.capture(id); resp.Status != http.StatusOK {
			t.Fatalf("capture %s: status=%d body=%s", key, resp.Status, resp.Body)
		}
		return id
	}

	// recon-pay-matched: 5000, captured, present in CSV as succeeded → matched.
	capture("recon-pay-matched", 5000)

	// recon-pay-refunded: 2000 captured + refund recon-refund-1 (500) → matched.
	refundedID := capture("recon-pay-refunded", 2000)
	refundResp := env.refund(refundedID, "recon-refund-1", i64(500), "recon fixture")
	if refundResp.Status != http.StatusCreated {
		t.Fatalf("fixture refund: status=%d body=%s", refundResp.Status, refundResp.Body)
	}
	refObj := refundResp.json(t)["refund"].(map[string]any)
	if refObj["external_ref"] != "ref_ab583ea3ba9d602d" {
		t.Fatalf("fixture refund external_ref mismatch: %v", refObj["external_ref"])
	}

	// recon-pay-missing-provider: 2500 captured, absent from CSV.
	capture("recon-pay-missing-provider", 2500)

	// recon-pay-amount-mismatch: 3000 captured, CSV says 3100.
	capture("recon-pay-amount-mismatch", 3000)

	// recon-pay-status-mismatch: 4500 captured, CSV says failed.
	capture("recon-pay-status-mismatch", 4500)

	// recon-pay-duplicate: 1200 captured, appears twice in CSV.
	capture("recon-pay-duplicate", 1200)
	return merchant, customer
}

func TestReconciliationFixtureClassificationsAndIdempotency(t *testing.T) {
	env := newEnv(t, envOptions{})
	setupReconFixtures(t, env)

	data, err := os.ReadFile(filepath.Join("..", "..", "testdata", "statement.csv"))
	if err != nil {
		t.Fatalf("read fixture statement: %v", err)
	}
	sum := sha256.Sum256(data)
	wantHash := hex.EncodeToString(sum[:])

	resp := env.uploadStatement("statement.csv", data, nil)
	if resp.Status != http.StatusCreated {
		t.Fatalf("upload statement: status=%d body=%s", resp.Status, resp.Body)
	}
	report := resp.json(t)
	batchID, _ := report["id"].(string)
	if batchID == "" {
		t.Fatalf("missing batch id: %s", resp.Body)
	}
	if report["file_hash"] != wantHash {
		t.Fatalf("file_hash mismatch: %v vs %s", report["file_hash"], wantHash)
	}
	today := time.Now().UTC().Format("2006-01-02")
	if report["period_from"] != today || report["period_to"] != today {
		t.Fatalf("expected default period %s, got %v..%v", today, report["period_from"], report["period_to"])
	}
	if report["statement_file"] != "statement.csv" {
		t.Fatalf("unexpected statement_file: %v", report["statement_file"])
	}

	summary := report["summary"].(map[string]any)
	want := map[string]float64{
		"matched":                4,
		"duplicate_in_statement": 1,
		"missing_in_internal":    1,
		"missing_in_provider":    1,
		"amount_mismatch":        1,
		"status_mismatch":        1,
	}
	for class, count := range want {
		if summary[class] != count {
			t.Fatalf("summary[%s] = %v, want %v; report=%s", class, summary[class], count, resp.Body)
		}
	}
	if len(summary) != 6 {
		t.Fatalf("summary must contain all 6 classes: %s", resp.Body)
	}
	if report["items_total"].(float64) != 9 {
		t.Fatalf("expected items_total 9, got %v", report["items_total"])
	}

	examples := report["examples"].(map[string]any)
	if len(examples) != 6 {
		t.Fatalf("expected examples for 6 classes: %s", resp.Body)
	}
	checkExample := func(class, externalRef string) map[string]any {
		t.Helper()
		list, ok := examples[class].([]any)
		if !ok || len(list) == 0 {
			t.Fatalf("no examples for %s: %s", class, resp.Body)
		}
		for _, it := range list {
			m := it.(map[string]any)
			if m["external_ref"] == externalRef {
				return m
			}
		}
		t.Fatalf("example %s not found in class %s: %s", externalRef, class, resp.Body)
		return nil
	}
	matchedRefund := checkExample("matched", "ref_ab583ea3ba9d602d")
	if matchedRefund["amount_minor"].(float64) != 500 {
		t.Fatalf("unexpected matched refund example: %v", matchedRefund)
	}
	dup := checkExample("duplicate_in_statement", "pay_40efeb0e65d746f7")
	if dup["details"].(map[string]any)["first_row_index"] == nil {
		t.Fatalf("duplicate example missing details: %v", dup)
	}
	amt := checkExample("amount_mismatch", "pay_a822f0bfca94b3d8")
	amtDetails := amt["details"].(map[string]any)
	if amt["amount_minor"].(float64) != 3100 || amtDetails["expected_amount_minor"].(float64) != 3000 {
		t.Fatalf("unexpected amount_mismatch example: %v", amt)
	}
	st := checkExample("status_mismatch", "pay_0001b96096f17c02")
	if st["details"].(map[string]any)["statement_status"] != "failed" || st["details"].(map[string]any)["expected_status"] != "succeeded" {
		t.Fatalf("unexpected status_mismatch example: %v", st)
	}
	missingInt := checkExample("missing_in_internal", "pay_ext_unknown_001")
	if missingInt["amount_minor"].(float64) != 999 {
		t.Fatalf("unexpected missing_in_internal example: %v", missingInt)
	}
	missingProv := checkExample("missing_in_provider", "pay_053a180072298b66")
	if missingProv["amount_minor"].(float64) != 2500 {
		t.Fatalf("unexpected missing_in_provider example: %v", missingProv)
	}

	// Same file bytes → 200, same batch id and identical report.
	again := env.uploadStatement("statement.csv", data, nil)
	if again.Status != http.StatusOK {
		t.Fatalf("re-upload same file: status=%d body=%s", again.Status, again.Body)
	}
	if again.json(t)["id"] != batchID || again.json(t)["items_total"].(float64) != 9 {
		t.Fatalf("same file must return same batch: %s", again.Body)
	}

	// GET report with examples_limit.
	getResp := env.request(http.MethodGet, "/v1/reconciliations/"+batchID+"?examples_limit=1", nil, nil)
	if getResp.Status != http.StatusOK {
		t.Fatalf("get reconciliation: status=%d body=%s", getResp.Status, getResp.Body)
	}
	getBody := getResp.json(t)
	if getBody["id"] != batchID || getBody["summary"].(map[string]any)["matched"].(float64) != 4 {
		t.Fatalf("unexpected GET report: %s", getResp.Body)
	}
	for class, list := range getBody["examples"].(map[string]any) {
		if len(list.([]any)) > 1 {
			t.Fatalf("examples_limit=1 violated for %s: %d examples", class, len(list.([]any)))
		}
	}
	if bad := env.request(http.MethodGet, "/v1/reconciliations/"+batchID+"?examples_limit=0", nil, nil); bad.Status != http.StatusBadRequest || bad.errorCode(t) != "validation_error" {
		t.Fatalf("examples_limit=0: status=%d body=%s", bad.Status, bad.Body)
	}
	if bad := env.request(http.MethodGet, "/v1/reconciliations/"+batchID+"?examples_limit=51", nil, nil); bad.Status != http.StatusBadRequest || bad.errorCode(t) != "validation_error" {
		t.Fatalf("examples_limit=51: status=%d body=%s", bad.Status, bad.Body)
	}
	if maxOK := env.request(http.MethodGet, "/v1/reconciliations/"+batchID+"?examples_limit=50", nil, nil); maxOK.Status != http.StatusOK {
		t.Fatalf("examples_limit=50: status=%d body=%s", maxOK.Status, maxOK.Body)
	}
	if missing := env.request(http.MethodGet, "/v1/reconciliations/00000000-0000-4000-8000-000000000099", nil, nil); missing.Status != http.StatusNotFound || missing.errorCode(t) != "not_found" {
		t.Fatalf("unknown batch: status=%d body=%s", missing.Status, missing.Body)
	}
	if nonUUID := env.request(http.MethodGet, "/v1/reconciliations/not-a-uuid", nil, nil); nonUUID.Status != http.StatusNotFound || nonUUID.errorCode(t) != "not_found" {
		t.Fatalf("non-uuid batch: status=%d body=%s", nonUUID.Status, nonUUID.Body)
	}

	// A modified file creates a new batch (201). Restricting the period to
	// yesterday excludes today's internal payments from missing_in_provider,
	// while CSV rows are still classified.
	modified := append(append([]byte(nil), data...), '\n')
	yesterday := time.Now().UTC().AddDate(0, 0, -1).Format("2006-01-02")
	scoped := env.uploadStatement("statement.csv", modified, map[string]string{
		"period_from": yesterday,
		"period_to":   yesterday,
	})
	if scoped.Status != http.StatusCreated {
		t.Fatalf("modified file: status=%d body=%s", scoped.Status, scoped.Body)
	}
	scopedBody := scoped.json(t)
	if scopedBody["id"] == batchID {
		t.Fatalf("modified file must create a new batch")
	}
	if scopedBody["period_from"] != yesterday || scopedBody["period_to"] != yesterday {
		t.Fatalf("period fields not echoed: %s", scoped.Body)
	}
	scopedSummary := scopedBody["summary"].(map[string]any)
	if scopedSummary["missing_in_provider"].(float64) != 0 || scopedBody["items_total"].(float64) != 8 {
		t.Fatalf("expected no missing_in_provider outside period: %s", scoped.Body)
	}
	if scopedSummary["matched"].(float64) != 4 {
		t.Fatalf("CSV rows must be classified regardless of period: %s", scoped.Body)
	}
}

func TestReconciliationValidationErrors(t *testing.T) {
	env := newEnv(t, envOptions{})

	if resp := env.uploadStatement("statement.csv", []byte("external_ref,type,amount_minor,currency,occurred_at,status\n"), nil); resp.Status != http.StatusCreated {
		// A header-only statement has no rows and is valid.
		t.Fatalf("header-only statement: status=%d body=%s", resp.Status, resp.Body)
	}
	badCases := []struct {
		name string
		data string
	}{
		{"empty", ""},
		{"missing column", "external_ref,type,amount_minor,currency,occurred_at\npay_1,payment,100,RUB,2026-01-15T10:00:00Z\n"},
		{"bad type", "external_ref,type,amount_minor,currency,occurred_at,status\npay_1,transfer,100,RUB,2026-01-15T10:00:00Z,succeeded\n"},
		{"negative amount", "external_ref,type,amount_minor,currency,occurred_at,status\npay_1,payment,-100,RUB,2026-01-15T10:00:00Z,succeeded\n"},
		{"zero amount", "external_ref,type,amount_minor,currency,occurred_at,status\npay_1,payment,0,RUB,2026-01-15T10:00:00Z,succeeded\n"},
		{"bad currency", "external_ref,type,amount_minor,currency,occurred_at,status\npay_1,payment,100,RUBLE,2026-01-15T10:00:00Z,succeeded\n"},
		{"bad date", "external_ref,type,amount_minor,currency,occurred_at,status\npay_1,payment,100,RUB,15.01.2026,succeeded\n"},
		{"bad status", "external_ref,type,amount_minor,currency,occurred_at,status\npay_1,payment,100,RUB,2026-01-15T10:00:00Z,pending\n"},
		{"duplicate column", "external_ref,external_ref,type,amount_minor,currency,occurred_at,status\npay_1,pay_1,payment,100,RUB,2026-01-15T10:00:00Z,succeeded\n"},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			resp := env.uploadStatement("statement.csv", []byte(tc.data), nil)
			if resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
				t.Fatalf("expected validation_error, got status=%d body=%s", resp.Status, resp.Body)
			}
		})
	}

	valid := []byte("external_ref,type,amount_minor,currency,occurred_at,status\npay_x,payment,100,RUB,2026-01-15T10:00:00Z,succeeded\n")
	if resp := env.uploadStatement("statement.csv", valid, map[string]string{"period_from": "2026-01-16", "period_to": "2026-01-15"}); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("period_from > period_to: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.uploadStatement("statement.csv", valid, map[string]string{"period_from": "not-a-date"}); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("invalid period_from: status=%d body=%s", resp.Status, resp.Body)
	}
	if resp := env.request(http.MethodPost, "/v1/reconciliations", nil, []byte(`{}`)); resp.Status != http.StatusBadRequest || resp.errorCode(t) != "validation_error" {
		t.Fatalf("non-multipart reconciliation: status=%d body=%s", resp.Status, resp.Body)
	}
}
