// Command worker runs the event-side processes — outbox relay, catalog
// projection, and notification consumer — without the HTTP API, for when they
// are scaled independently. Running it alongside the API's in-process workers is
// safe: the relay uses SKIP LOCKED and consumers use distinct groups + dedup.
//
// It uses the same broker selection as the API (BROKER=auto|kafka|redis), so it
// runs against Redpanda locally or Redis Streams in the cloud with no change.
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
	"github.com/bobby-nandigam/blinkut/internal/platform/redisx"
	"github.com/bobby-nandigam/blinkut/internal/redisstream"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := config.Load()
	if err != nil {
		log.Error("config", "error", err)
		os.Exit(1)
	}
	if cfg.ActiveBroker() == "" {
		log.Error("worker requires an event backbone: set KAFKA_BROKERS or REDIS_URL")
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

	var pub outbox.Publisher
	var newSource func(context.Context, string) (consumer.Source, error)

	switch cfg.ActiveBroker() {
	case "kafka":
		kp := broker.NewPublisher(cfg.KafkaBrokers, cfg.KafkaTopic)
		defer kp.Close()
		pub = kp
		newSource = func(_ context.Context, g string) (consumer.Source, error) {
			return broker.NewSource(cfg.KafkaBrokers, cfg.KafkaTopic, g), nil
		}
	case "redis":
		rdb, err := redisx.Connect(ctx, cfg.RedisURL)
		if err != nil {
			log.Error("redis connect", "error", err)
			os.Exit(1)
		}
		defer rdb.Close()
		rs := redisstream.New(rdb, cfg.RedisStream, log)
		pub = rs.Publisher()
		newSource = func(ctx context.Context, g string) (consumer.Source, error) {
			return rs.Source(ctx, g)
		}
	}

	go outbox.NewRelay(pool, pub, cfg.RelayBatch, log).Run(ctx, cfg.RelayInterval)

	start := func(name string, handle consumer.Handler) {
		src, err := newSource(ctx, name)
		if err != nil {
			log.Error("consumer source", "consumer", name, "error", err)
			return
		}
		go consumer.NewRunner(name, src, pool, handle, log).Run(ctx)
	}

	cat := catalog.NewService(pool)
	start(catalog.ConsumerName, cat.Project)

	notif := notification.New(pool, log)
	start(notification.ConsumerName, notif.Handle)

	log.Info("worker running", "broker", cfg.ActiveBroker())
	<-ctx.Done()
	log.Info("worker shutting down")
}
