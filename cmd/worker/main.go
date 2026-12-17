// Command worker runs the outbox relay, webhook consumer and maintenance jobs.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"payments-lab/internal/config"
	"payments-lab/internal/metrics"
	"payments-lab/internal/outbox"
	"payments-lab/internal/queue"
	"payments-lab/internal/store"
)

func main() {
	if err := run(); err != nil {
		slog.Error("worker exited with error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := store.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	if cfg.MigrateOnStart {
		if err := store.Migrate(cfg.DatabaseURL); err != nil {
			return err
		}
		logger.Info("migrations applied")
	}

	st := store.New(pool)
	m := metrics.NewWorker()
	q := queue.New(cfg.RabbitMQURL, cfg.RetryDelays(), logger)
	defer q.Close()

	relay := outbox.NewRelay(st, q, outbox.RelayConfig{
		PollInterval: cfg.OutboxPollInterval,
		BatchSize:    100,
		MaxAttempts:  cfg.OutboxMaxAttempts,
	}, logger, m)

	sender := outbox.NewWebhookSender(cfg.WebhookURL, cfg.WebhookSecret, 5*time.Second)
	consumer := outbox.NewConsumer(st, q, sender, outbox.ConsumerConfig{
		MaxAttempts: cfg.ConsumerMaxAttempts,
	}, logger, m)

	workerCtx, cancelWorker := context.WithCancel(ctx)
	defer cancelWorker()

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		relay.Run(workerCtx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := consumer.Run(workerCtx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("webhook consumer stopped", "error", err)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		maintenanceLoop(workerCtx, cfg, st, logger)
	}()

	metricsSrv := &http.Server{
		Addr:              ":" + strconv.Itoa(cfg.WorkerMetricsPort),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", m.Handler())
	metricsMux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})
	metricsSrv.Handler = metricsMux

	metricsErr := make(chan error, 1)
	go func() {
		logger.Info("worker started",
			"metrics_port", cfg.WorkerMetricsPort,
			"payment_ttl", cfg.PaymentTTL.String(),
			"expiry_interval", cfg.ExpiryInterval.String(),
			"retry_base_delay", cfg.RetryBaseDelay.String(),
			"outbox_poll_interval", cfg.OutboxPollInterval.String(),
		)
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			metricsErr <- err
			return
		}
		metricsErr <- nil
	}()

	select {
	case err := <-metricsErr:
		cancelWorker()
		if !waitGroupWithTimeout(&wg, workerShutdownTimeout) {
			logger.Warn("worker shutdown timed out waiting for background loops")
		}
		return err
	case <-ctx.Done():
	}

	logger.Info("shutdown signal received, stopping worker")
	shutdownStarted := time.Now()
	cancelWorker()
	if !waitGroupWithTimeout(&wg, 5*time.Second) {
		logger.Warn("worker background loops did not stop within 5s")
	}

	remaining := workerShutdownTimeout - time.Since(shutdownStarted)
	if remaining < 0 {
		remaining = 0
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), remaining)
	defer cancel()
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Warn("metrics server shutdown error", "error", err)
	}
	if err := <-metricsErr; err != nil {
		return err
	}
	logger.Info("graceful shutdown complete")
	return nil
}

const workerShutdownTimeout = 10 * time.Second

// waitGroupWithTimeout waits for wg but never longer than timeout.
func waitGroupWithTimeout(wg *sync.WaitGroup, timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

func maintenanceLoop(ctx context.Context, cfg config.Config, st *store.Store, logger *slog.Logger) {
	expiryTicker := time.NewTicker(cfg.ExpiryInterval)
	defer expiryTicker.Stop()
	cleanupTicker := time.NewTicker(cfg.IdempotencyCleanupInterval)
	defer cleanupTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-expiryTicker.C:
			expired, err := st.ExpirePayments(ctx, cfg.PaymentTTL, 100)
			if err != nil {
				if ctx.Err() == nil {
					logger.Error("payment expiry sweep failed", "error", err)
				}
				continue
			}
			if expired > 0 {
				logger.Info("expired authorized payments", "count", expired)
			}
		case <-cleanupTicker.C:
			deleted, err := st.CleanupIdempotencyKeys(ctx, time.Now().UTC())
			if err != nil {
				if ctx.Err() == nil {
					logger.Error("idempotency cleanup failed", "error", err)
				}
				continue
			}
			if deleted > 0 {
				logger.Info("cleaned up expired idempotency keys", "count", deleted)
			}
		}
	}
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}
