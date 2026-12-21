// Command expiry-worker runs only the reservation-expiry loop, for when it is
// scaled separately from the API. It shares the same ExpireDue logic, so running
// it alongside the API's in-process worker is safe (FOR UPDATE SKIP LOCKED).
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/bobby-nandigam/blinkut/internal/inventory"
	"github.com/bobby-nandigam/blinkut/internal/platform/config"
	"github.com/bobby-nandigam/blinkut/internal/platform/db"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := config.Load()
	if err != nil {
		log.Error("config", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := db.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Error("database connect", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	svc := inventory.NewService(inventory.NewPostgresRepo(pool), int(cfg.ReservationTTL.Seconds()))
	log.Info("expiry worker running", "interval", cfg.ExpiryInterval.String())
	inventory.RunExpiryWorker(ctx, svc, cfg.ExpiryInterval, cfg.ExpiryBatch, log)
}
