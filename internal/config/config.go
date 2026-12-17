package config

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config contains all runtime settings, loaded from environment variables.
// It is intentionally a single flat structure shared by api, worker, recon,
// migrate and mock-webhook binaries.
type Config struct {
	// Required / core (§11).
	DatabaseURL       string
	RabbitMQURL       string
	RedisURL          string
	APIKeys           []string
	MaxAmountMinor    int64
	AllowedCurrencies []string
	OutboxMaxAttempts int
	Port              int

	// Extension settings (§20.9).
	FeeBPS                     int64
	WebhookURL                 string
	WebhookSecret              string
	ConsumerMaxAttempts        int
	RetryBaseDelay             time.Duration
	PaymentTTL                 time.Duration
	IdempotencyTTL             time.Duration
	ExpiryInterval             time.Duration
	OutboxPollInterval         time.Duration
	IdempotencyCleanupInterval time.Duration
	FailFirstN                 int
	RateLimitRPS               int
	LogLevel                   string
	MigrateOnStart             bool
	WorkerMetricsPort          int
}

const (
	defaultDatabaseURL   = ""
	defaultRabbitMQURL   = "amqp://payments:payments@rabbitmq:5672/"
	defaultAPIKeys       = "demo"
	defaultMaxAmount     = 100_000_000
	defaultCurrencies    = "RUB,USD,EUR"
	defaultFeeBPS        = 300
	defaultOutboxMax     = 5
	defaultPort          = 8080
	defaultWebhookURL    = "http://mock-webhook:9000/hook"
	defaultWebhookSecret = "demo-webhook-secret"
	defaultConsumerMax   = 5
	defaultRetryBase     = time.Second
	defaultPaymentTTL    = 15 * time.Minute
	defaultIdemTTL       = 24 * time.Hour
	defaultExpiryInt     = 5 * time.Second
	defaultOutboxPoll    = time.Second
	defaultIdemCleanup   = 10 * time.Minute
	defaultRateLimitRPS  = 100
	defaultLogLevel      = "info"
	defaultWorkerPort    = 9091
)

// Load reads configuration from the process environment.
func Load() (Config, error) {
	return LoadFrom(os.Getenv)
}

// LoadFrom reads configuration using the supplied lookup function (useful in tests).
func LoadFrom(getenv func(string) string) (Config, error) {
	cfg := Config{}
	var err error

	cfg.DatabaseURL = strings.TrimSpace(getenv("DATABASE_URL"))
	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("DATABASE_URL is required")
	}

	cfg.RabbitMQURL = envOr(getenv, "RABBITMQ_URL", defaultRabbitMQURL)
	if _, err := url.Parse(cfg.RabbitMQURL); err != nil {
		return Config{}, fmt.Errorf("RABBITMQ_URL: %w", err)
	}
	cfg.RedisURL = strings.TrimSpace(getenv("REDIS_URL"))

	cfg.APIKeys = splitList(envOr(getenv, "API_KEYS", defaultAPIKeys))
	if len(cfg.APIKeys) == 0 {
		return Config{}, errors.New("API_KEYS must contain at least one key")
	}

	if cfg.MaxAmountMinor, err = envInt64(getenv, "MAX_AMOUNT_MINOR", defaultMaxAmount); err != nil {
		return Config{}, err
	}
	if cfg.MaxAmountMinor <= 0 {
		return Config{}, errors.New("MAX_AMOUNT_MINOR must be positive")
	}

	cfg.AllowedCurrencies = splitList(envOr(getenv, "ALLOWED_CURRENCIES", defaultCurrencies))
	if len(cfg.AllowedCurrencies) == 0 {
		return Config{}, errors.New("ALLOWED_CURRENCIES must not be empty")
	}
	for _, c := range cfg.AllowedCurrencies {
		if len(c) != 3 {
			return Config{}, fmt.Errorf("ALLOWED_CURRENCIES: invalid currency %q", c)
		}
	}

	if cfg.FeeBPS, err = envInt64(getenv, "FEE_BPS", defaultFeeBPS); err != nil {
		return Config{}, err
	}
	if cfg.FeeBPS < 0 || cfg.FeeBPS > 10000 {
		return Config{}, errors.New("FEE_BPS must be in [0, 10000]")
	}

	if cfg.OutboxMaxAttempts, err = envInt(getenv, "OUTBOX_MAX_ATTEMPTS", defaultOutboxMax); err != nil {
		return Config{}, err
	}
	if cfg.OutboxMaxAttempts < 1 {
		return Config{}, errors.New("OUTBOX_MAX_ATTEMPTS must be >= 1")
	}

	if cfg.Port, err = envInt(getenv, "PORT", defaultPort); err != nil {
		return Config{}, err
	}
	if cfg.Port < 1 || cfg.Port > 65535 {
		return Config{}, errors.New("PORT must be in [1, 65535]")
	}

	cfg.WebhookURL = strings.TrimSpace(envOr(getenv, "WEBHOOK_URL", defaultWebhookURL))
	u, err := url.Parse(cfg.WebhookURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return Config{}, errors.New("WEBHOOK_URL must be an absolute URL")
	}
	cfg.WebhookSecret = envOr(getenv, "WEBHOOK_SECRET", defaultWebhookSecret)
	if cfg.WebhookSecret == "" {
		return Config{}, errors.New("WEBHOOK_SECRET must not be empty")
	}

	if cfg.ConsumerMaxAttempts, err = envInt(getenv, "CONSUMER_MAX_ATTEMPTS", defaultConsumerMax); err != nil {
		return Config{}, err
	}
	if cfg.ConsumerMaxAttempts < 1 {
		return Config{}, errors.New("CONSUMER_MAX_ATTEMPTS must be >= 1")
	}

	durations := []struct {
		name      string
		key       string
		def       time.Duration
		allowZero bool
		target    *time.Duration
	}{
		{name: "RETRY_BASE_DELAY", key: "RETRY_BASE_DELAY", def: defaultRetryBase, target: &cfg.RetryBaseDelay},
		{name: "PAYMENT_TTL", key: "PAYMENT_TTL", def: defaultPaymentTTL, target: &cfg.PaymentTTL},
		{name: "IDEMPOTENCY_TTL", key: "IDEMPOTENCY_TTL", def: defaultIdemTTL, target: &cfg.IdempotencyTTL},
		{name: "EXPIRY_INTERVAL", key: "EXPIRY_INTERVAL", def: defaultExpiryInt, target: &cfg.ExpiryInterval},
		{name: "OUTBOX_POLL_INTERVAL", key: "OUTBOX_POLL_INTERVAL", def: defaultOutboxPoll, target: &cfg.OutboxPollInterval},
		{name: "IDEMPOTENCY_CLEANUP_INTERVAL", key: "IDEMPOTENCY_CLEANUP_INTERVAL", def: defaultIdemCleanup, target: &cfg.IdempotencyCleanupInterval},
	}
	for _, d := range durations {
		v, err := envDuration(getenv, d.key, d.def)
		if err != nil {
			return Config{}, err
		}
		if v <= 0 {
			return Config{}, fmt.Errorf("%s must be positive", d.name)
		}
		*d.target = v
	}

	if cfg.FailFirstN, err = envInt(getenv, "FAIL_FIRST_N", 0); err != nil {
		return Config{}, err
	}
	if cfg.FailFirstN < 0 {
		return Config{}, errors.New("FAIL_FIRST_N must be >= 0")
	}

	if cfg.RateLimitRPS, err = envInt(getenv, "RATE_LIMIT_RPS", defaultRateLimitRPS); err != nil {
		return Config{}, err
	}
	if cfg.RateLimitRPS < 0 {
		return Config{}, errors.New("RATE_LIMIT_RPS must be >= 0")
	}

	cfg.LogLevel = strings.ToLower(strings.TrimSpace(envOr(getenv, "LOG_LEVEL", defaultLogLevel)))
	switch cfg.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return Config{}, fmt.Errorf("LOG_LEVEL: unsupported level %q", cfg.LogLevel)
	}

	cfg.MigrateOnStart, err = envBool(getenv, "MIGRATE_ON_START", true)
	if err != nil {
		return Config{}, err
	}

	if cfg.WorkerMetricsPort, err = envInt(getenv, "WORKER_METRICS_PORT", defaultWorkerPort); err != nil {
		return Config{}, err
	}
	if cfg.WorkerMetricsPort < 1 || cfg.WorkerMetricsPort > 65535 {
		return Config{}, errors.New("WORKER_METRICS_PORT must be in [1, 65535]")
	}

	return cfg, nil
}

// ValidAPIKey reports whether key is one of the configured API keys.
// Comparison is constant-time to avoid trivial timing attacks.
func (c Config) ValidAPIKey(key string) bool {
	ok := false
	for _, candidate := range c.APIKeys {
		if subtle.ConstantTimeCompare([]byte(key), []byte(candidate)) == 1 {
			ok = true
		}
	}
	return ok
}

// RetryDelays returns consumer retry queue delays: base * 2^k for k=0..4.
func (c Config) RetryDelays() []time.Duration {
	delays := make([]time.Duration, 5)
	for k := range delays {
		delays[k] = c.RetryBaseDelay << k
	}
	return delays
}

// RateLimitEnabled reports whether Redis-backed rate limiting is active.
func (c Config) RateLimitEnabled() bool {
	return c.RedisURL != "" && c.RateLimitRPS > 0
}

func envOr(getenv func(string) string, key, def string) string {
	if v := strings.TrimSpace(getenv(key)); v != "" {
		return v
	}
	return def
}

func splitList(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func envInt64(getenv func(string) string, key string, def int64) (int64, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return def, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return v, nil
}

func envInt(getenv func(string) string, key string, def int) (int, error) {
	v, err := envInt64(getenv, key, int64(def))
	if err != nil {
		return 0, err
	}
	return int(v), nil
}

func envDuration(getenv func(string) string, key string, def time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return def, nil
	}
	v, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return v, nil
}

func envBool(getenv func(string) string, key string, def bool) (bool, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return def, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s: %w", key, err)
	}
	return v, nil
}
