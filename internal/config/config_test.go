package config

import (
	"testing"
	"time"
)

func envFrom(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := LoadFrom(envFrom(map[string]string{"DATABASE_URL": "postgres://x"}))
	if err != nil {
		t.Fatalf("LoadFrom defaults: %v", err)
	}
	if cfg.Port != 8080 || cfg.OutboxMaxAttempts != 5 || cfg.FeeBPS != 300 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.MaxAmountMinor != 100_000_000 || len(cfg.AllowedCurrencies) != 3 {
		t.Fatalf("unexpected money defaults: %+v", cfg)
	}
	if cfg.PaymentTTL != 15*time.Minute || cfg.IdempotencyTTL != 24*time.Hour {
		t.Fatalf("unexpected TTL defaults: %+v", cfg)
	}
	if !cfg.MigrateOnStart || cfg.WorkerMetricsPort != 9091 {
		t.Fatalf("unexpected worker defaults: %+v", cfg)
	}
	if !cfg.ValidAPIKey("demo") || cfg.ValidAPIKey("other") || cfg.ValidAPIKey("") {
		t.Fatal("unexpected API key validation")
	}
	if cfg.RateLimitEnabled() {
		t.Fatal("rate limit must be disabled without REDIS_URL")
	}
	if got := cfg.RetryDelays(); len(got) != 5 || got[0] != time.Second || got[4] != 16*time.Second {
		t.Fatalf("unexpected retry delays: %v", got)
	}
}

func TestLoadCustom(t *testing.T) {
	cfg, err := LoadFrom(envFrom(map[string]string{
		"DATABASE_URL":                 "postgres://db",
		"REDIS_URL":                    "redis://localhost:6379/0",
		"API_KEYS":                     " k1 , k2 ",
		"MAX_AMOUNT_MINOR":             "5000",
		"ALLOWED_CURRENCIES":           "USD",
		"FEE_BPS":                      "0",
		"OUTBOX_MAX_ATTEMPTS":          "7",
		"PORT":                         "9001",
		"WEBHOOK_URL":                  "http://localhost:9000/hook",
		"WEBHOOK_SECRET":               "s3cret",
		"CONSUMER_MAX_ATTEMPTS":        "3",
		"RETRY_BASE_DELAY":             "50ms",
		"PAYMENT_TTL":                  "1m",
		"IDEMPOTENCY_TTL":              "2h",
		"EXPIRY_INTERVAL":              "100ms",
		"OUTBOX_POLL_INTERVAL":         "20ms",
		"IDEMPOTENCY_CLEANUP_INTERVAL": "30m",
		"FAIL_FIRST_N":                 "5",
		"RATE_LIMIT_RPS":               "3",
		"LOG_LEVEL":                    "DEBUG",
		"MIGRATE_ON_START":             "false",
		"WORKER_METRICS_PORT":          "9092",
	}))
	if err != nil {
		t.Fatalf("LoadFrom custom: %v", err)
	}
	if len(cfg.APIKeys) != 2 || !cfg.ValidAPIKey("k1") || !cfg.ValidAPIKey("k2") {
		t.Fatalf("unexpected API keys: %v", cfg.APIKeys)
	}
	if cfg.MaxAmountMinor != 5000 || cfg.FeeBPS != 0 || cfg.OutboxMaxAttempts != 7 || cfg.FailFirstN != 5 {
		t.Fatalf("unexpected numeric config: %+v", cfg)
	}
	if cfg.RetryBaseDelay != 50*time.Millisecond || cfg.RetryDelays()[2] != 200*time.Millisecond {
		t.Fatalf("unexpected retry delays: %v", cfg.RetryDelays())
	}
	if !cfg.RateLimitEnabled() {
		t.Fatal("rate limit should be enabled with REDIS_URL and RPS > 0")
	}
	if cfg.LogLevel != "debug" || cfg.MigrateOnStart || cfg.WorkerMetricsPort != 9092 {
		t.Fatalf("unexpected misc config: %+v", cfg)
	}
}

func TestLoadValidationErrors(t *testing.T) {
	base := map[string]string{"DATABASE_URL": "postgres://x"}
	cases := []struct {
		name string
		key  string
		val  string
	}{
		{"missing database", "DATABASE_URL", ""},
		{"bad max amount", "MAX_AMOUNT_MINOR", "abc"},
		{"zero max amount", "MAX_AMOUNT_MINOR", "0"},
		{"empty currencies", "ALLOWED_CURRENCIES", " , "},
		{"bad currency", "ALLOWED_CURRENCIES", "RUBLE"},
		{"bad fee bps", "FEE_BPS", "10001"},
		{"negative fee", "FEE_BPS", "-1"},
		{"bad outbox attempts", "OUTBOX_MAX_ATTEMPTS", "0"},
		{"bad port", "PORT", "70000"},
		{"bad webhook url", "WEBHOOK_URL", "not-a-url"},
		{"bad consumer attempts", "CONSUMER_MAX_ATTEMPTS", "0"},
		{"bad duration", "RETRY_BASE_DELAY", "soon"},
		{"zero duration", "PAYMENT_TTL", "0s"},
		{"negative fail first", "FAIL_FIRST_N", "-1"},
		{"negative rps", "RATE_LIMIT_RPS", "-1"},
		{"bad log level", "LOG_LEVEL", "verbose"},
		{"bad migrate flag", "MIGRATE_ON_START", "maybe"},
		{"bad worker port", "WORKER_METRICS_PORT", "0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := map[string]string{}
			for k, v := range base {
				m[k] = v
			}
			m[tc.key] = tc.val
			if _, err := LoadFrom(envFrom(m)); err == nil {
				t.Fatalf("expected error for %s=%q", tc.key, tc.val)
			}
		})
	}
}
