// Package pipeline_test is an end-to-end test of the event path across a real
// broker: inventory write -> outbox -> relay -> Redpanda -> consumers ->
// catalog read model + notifications. Skipped unless both TEST_DATABASE_URL and
// KAFKA_BROKERS are set.
package pipeline_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/broker"
	"github.com/bobby-nandigam/blinkut/internal/catalog"
	"github.com/bobby-nandigam/blinkut/internal/consumer"
	"github.com/bobby-nandigam/blinkut/internal/inventory"
	"github.com/bobby-nandigam/blinkut/internal/notification"
	"github.com/bobby-nandigam/blinkut/internal/outbox"
	"github.com/bobby-nandigam/blinkut/internal/testdb"
	"log/slog"
)

func TestEndToEndEventPipeline(t *testing.T) {
	brokersEnv := os.Getenv("KAFKA_BROKERS")
	if brokersEnv == "" {
		t.Skip("KAFKA_BROKERS not set; skipping broker integration test")
	}
	brokers := []string{brokersEnv}
	topic := "blinkut.events.test"

	pool := testdb.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := broker.EnsureTopic(ctx, brokers, topic, 4); err != nil {
		t.Logf("ensure topic: %v (continuing)", err)
	}

	inv := inventory.NewService(inventory.NewPostgresRepo(pool), 120)
	cat := catalog.NewService(pool)
	notif := notification.New(pool, slog.Default())

	// Seed catalog + inventory, then confirm a reservation (produces events).
	if err := cat.Upsert(ctx, catalog.Product{StoreID: "s1", ProductID: "p1", Name: "p1", PriceCents: 999, AvailableCached: 100}); err != nil {
		t.Fatal(err)
	}
	if err := inv.Seed(ctx, "s1", "p1", 100); err != nil {
		t.Fatal(err)
	}
	res, err := inv.Reserve(ctx, "s1", "p1", "u1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inv.Confirm(ctx, res.ID); err != nil { // available 100 -> 90
		t.Fatal(err)
	}

	// Create and expire a reservation to emit InventoryExpired (a notifiable
	// event). Net availability returns to 90, so the catalog target is stable.
	invExp := inventory.NewService(inventory.NewPostgresRepo(pool), 0)
	if _, err := invExp.Reserve(ctx, "s1", "p1", "u2", 5); err != nil { // 90 -> 85
		t.Fatal(err)
	}
	if _, err := invExp.ExpireDue(ctx, 100); err != nil { // 85 -> 90, emits InventoryExpired
		t.Fatal(err)
	}

	// Start both consumers (distinct groups) before publishing.
	go consumer.NewRunner("catalog-proj-test",
		broker.NewReader(brokers, topic, "catalog-proj-test"), pool, cat.Project, slog.Default()).Run(ctx)
	go consumer.NewRunner("notif-test",
		broker.NewReader(brokers, topic, "notif-test"), pool, notif.Handle, slog.Default()).Run(ctx)

	// Relay publishes committed outbox events to the broker.
	pub := broker.NewPublisher(brokers, topic)
	defer pub.Close()
	relay := outbox.NewRelay(pool, pub, 100, slog.Default())
	if _, err := relay.DrainOnce(ctx); err != nil {
		t.Fatalf("relay drain: %v", err)
	}

	// Catalog read model converges to post-confirm availability (90).
	if !eventually(t, 20*time.Second, func() bool {
		var n int
		_ = pool.QueryRow(ctx,
			`SELECT available_cached FROM catalog_products WHERE store_id='s1' AND product_id='p1'`).Scan(&n)
		return n == 90
	}) {
		var n int
		_ = pool.QueryRow(ctx,
			`SELECT available_cached FROM catalog_products WHERE store_id='s1' AND product_id='p1'`).Scan(&n)
		t.Fatalf("catalog read model never converged to 90, got %d", n)
	}

	// Notification worker turns InventoryExpired into a reservation_expired notice.
	if !eventually(t, 20*time.Second, func() bool {
		var n int
		_ = pool.QueryRow(ctx,
			`SELECT count(*) FROM notifications WHERE kind='reservation_expired'`).Scan(&n)
		return n >= 1
	}) {
		t.Fatal("notification worker produced no reservation_expired notification")
	}
}

func eventually(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return false
}
