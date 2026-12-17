// Command migrate applies embedded SQL migrations and exits.
package main

import (
	"log/slog"
	"os"

	"payments-lab/internal/config"
	"payments-lab/internal/store"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("migrate config error", "error", err)
		os.Exit(1)
	}
	if err := store.Migrate(cfg.DatabaseURL); err != nil {
		slog.Error("migrate failed", "error", err)
		os.Exit(1)
	}
	slog.Info("migrations applied")
}
