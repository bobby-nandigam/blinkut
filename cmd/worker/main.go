// Command worker runs the event-side processes — outbox relay, catalog
// projection, and notification consumer — without the HTTP API, for when they
// are scaled independently. Running it alongside the API's in-process workers is
// safe: the relay uses SKIP LOCKED and consumers use distinct groups + dedup.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/bobby-nandigam/blinkut/internal/broker"
	"github.com/bobby-nandigam/blinkut/internal/catalog"
	"github.com/bobby-nandigam/blinkut/internal/consumer"
	"github.com/bobby-nandigam/blinkut/internal/notification"
	"github.com/bobby-nandigam/blinkut/internal/outbox"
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
	if len(cfg.KafkaBrokers) == 0 {
		log.Error("worker requires KAFKA_BROKERS")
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

	pub := broker.NewPublisher(cfg.KafkaBrokers, cfg.KafkaTopic)
	defer pub.Close()

	go outbox.NewRelay(pool, pub, cfg.RelayBatch, log).Run(ctx, cfg.RelayInterval)

	cat := catalog.NewService(pool)
	go consumer.NewRunner(catalog.ConsumerName,
		broker.NewReader(cfg.KafkaBrokers, cfg.KafkaTopic, catalog.ConsumerName),
		pool, cat.Project, log).Run(ctx)

	notif := notification.New(pool, log)
	go consumer.NewRunner(notification.ConsumerName,
		broker.NewReader(cfg.KafkaBrokers, cfg.KafkaTopic, notification.ConsumerName),
		pool, notif.Handle, log).Run(ctx)

	log.Info("worker running", "topic", cfg.KafkaTopic)
	<-ctx.Done()
	log.Info("worker shutting down")
}
