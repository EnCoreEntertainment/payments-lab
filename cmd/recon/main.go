// Command recon runs provider statement reconciliation from the command line.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"payments-lab/internal/config"
	"payments-lab/internal/store"
)

func main() {
	if err := run(); err != nil {
		slog.Error("recon failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	filePath := flag.String("file", "testdata/statement.csv", "path to the provider statement CSV")
	periodFrom := flag.String("period-from", "", "period start date YYYY-MM-DD (default today UTC)")
	periodTo := flag.String("period-to", "", "period end date YYYY-MM-DD (default today UTC)")
	examplesLimit := flag.Int("examples-limit", 5, "number of examples per classification")
	flag.Parse()

	cfg, err := config.Load()
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx := context.Background()
	pool, err := store.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	if cfg.MigrateOnStart {
		if err := store.Migrate(cfg.DatabaseURL); err != nil {
			return err
		}
	}

	data, err := os.ReadFile(*filePath)
	if err != nil {
		return fmt.Errorf("read statement: %w", err)
	}
	st := store.New(pool)
	batchID, created, err := st.RunReconciliation(ctx, *filePath, data, *periodFrom, *periodTo)
	if err != nil {
		return err
	}
	report, err := st.GetReconciliationReport(ctx, batchID, *examplesLimit)
	if err != nil {
		return err
	}
	out, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(out))
	logger.Info("reconciliation finished", "batch_id", batchID, "created", created, "items_total", report.ItemsTotal)
	return nil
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
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
}
