// Redis Streams variant of the end-to-end event pipeline, plus the chaos test
// (good-to-have G1): a consumer is "killed" mid-flow with messages delivered but
// not acked, and a restarted consumer recovers them and converges the read model
// exactly-once. Skipped unless TEST_DATABASE_URL and REDIS_URL are both set.
package pipeline_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/catalog"
	"github.com/bobby-nandigam/blinkut/internal/consumer"
	"github.com/bobby-nandigam/blinkut/internal/inventory"
	"github.com/bobby-nandigam/blinkut/internal/notification"
	"github.com/bobby-nandigam/blinkut/internal/outbox"
	"github.com/bobby-nandigam/blinkut/internal/platform/redisx"
	"github.com/bobby-nandigam/blinkut/internal/redisstream"
	"github.com/bobby-nandigam/blinkut/internal/testdb"
	"github.com/jackc/pgx/v5/pgxpool"
)

func redisBroker(t *testing.T) *redisstream.Broker {
	t.Helper()
	url := os.Getenv("REDIS_URL")
	if url == "" {
		t.Skip("REDIS_URL not set; skipping Redis Streams test")
	}
	rdb, err := redisx.Connect(context.Background(), url)
	if err != nil {
		t.Fatalf("redis connect: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	// A unique stream per test keeps runs independent.
	stream := fmt.Sprintf("blinkut.test.%d", time.Now().UnixNano())
	return redisstream.New(rdb, stream, slog.Default())
}

// TestRedisEventPipeline proves the full event path works over Redis Streams:
// inventory write -> outbox -> relay -> Redis stream -> consumers -> read model.
func TestRedisEventPipeline(t *testing.T) {
	b := redisBroker(t)
	pool := testdb.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	inv := inventory.NewService(inventory.NewPostgresRepo(pool), 120)
	cat := catalog.NewService(pool)
	notif := notification.New(pool, slog.Default())

	mustUpsert(t, cat, ctx, "s1", "p1", 100)
	if err := inv.Seed(ctx, "s1", "p1", 100); err != nil {
		t.Fatal(err)
	}
	res, err := inv.Reserve(ctx, "s1", "p1", "u1", 10) // available 100 -> 90
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inv.Confirm(ctx, res.ID); err != nil {
		t.Fatal(err)
	}
	// Expire a short-TTL reservation to emit a notifiable InventoryExpired event.
	invExp := inventory.NewService(inventory.NewPostgresRepo(pool), 0)
	if _, err := invExp.Reserve(ctx, "s1", "p1", "u2", 5); err != nil { // 90 -> 85
		t.Fatal(err)
	}
	if _, err := invExp.ExpireDue(ctx, 100); err != nil { // 85 -> 90
		t.Fatal(err)
	}

	startSource(t, ctx, b, pool, catalog.ConsumerName, cat.Project)
	startSource(t, ctx, b, pool, notification.ConsumerName, notif.Handle)

	pub := b.Publisher()
	if _, err := outbox.NewRelay(pool, pub, 100, slog.Default()).DrainOnce(ctx); err != nil {
		t.Fatalf("relay drain: %v", err)
	}

	if !eventually(t, 20*time.Second, func() bool {
		return cachedAvailable(ctx, pool, "s1", "p1") == 90
	}) {
		t.Fatalf("catalog never converged to 90, got %d", cachedAvailable(ctx, pool, "s1", "p1"))
	}
	if !eventually(t, 20*time.Second, func() bool {
		var n int
		_ = pool.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE kind='reservation_expired'`).Scan(&n)
		return n >= 1
	}) {
		t.Fatal("notification worker produced no reservation_expired notification")
	}
}

// TestRedisConsumerChaosRecovery is the chaos test (G1): it kills a consumer
// mid-flow (messages delivered but not acked) and shows a restarted consumer
// recovers every event from its pending list and converges the read model
// exactly-once — nothing lost, nothing double-applied.
func TestRedisConsumerChaosRecovery(t *testing.T) {
	b := redisBroker(t)
	pool := testdb.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	inv := inventory.NewService(inventory.NewPostgresRepo(pool), 120)
	cat := catalog.NewService(pool)
	mustUpsert(t, cat, ctx, "s1", "p1", 100)
	if err := inv.Seed(ctx, "s1", "p1", 100); err != nil {
		t.Fatal(err)
	}
	// Five reservations: available 100 -> 50, emitting five InventoryReserved
	// events with strictly increasing aggregate_version. The last event's value
	// (50) is the convergence target regardless of delivery interleaving.
	for i := 0; i < 5; i++ {
		if _, err := inv.Reserve(ctx, "s1", "p1", fmt.Sprintf("u%d", i), 10); err != nil {
			t.Fatal(err)
		}
	}

	// Publish all five events to the stream.
	if _, err := outbox.NewRelay(pool, b.Publisher(), 100, slog.Default()).DrainOnce(ctx); err != nil {
		t.Fatalf("relay drain: %v", err)
	}

	// --- Crash: a consumer reads two messages and dies before acking or applying
	// them. They now sit in the group's pending-entries list, unprocessed. ---
	crashed, err := b.Source(ctx, catalog.ConsumerName)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := crashed.Fetch(ctx); err != nil { // fetched, deliberately NOT acked
			t.Fatalf("pre-crash fetch: %v", err)
		}
	}
	_ = crashed.Close() // process "dies" with two deliveries unacked

	if cachedAvailable(ctx, pool, "s1", "p1") != 100 {
		t.Fatalf("precondition: nothing should be applied yet, got %d", cachedAvailable(ctx, pool, "s1", "p1"))
	}

	// --- Restart: a new consumer in the same group recovers its pending entries
	// and processes the rest. ---
	recoverCtx, stop := context.WithCancel(ctx)
	defer stop()
	startSource(t, recoverCtx, b, pool, catalog.ConsumerName, cat.Project)

	if !eventually(t, 20*time.Second, func() bool {
		return cachedAvailable(ctx, pool, "s1", "p1") == 50
	}) {
		t.Fatalf("read model did not recover to 50 after crash, got %d", cachedAvailable(ctx, pool, "s1", "p1"))
	}

	// Exactly-once: the catalog consumer recorded each of the five events once.
	var processed int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM processed_events WHERE consumer=$1`, catalog.ConsumerName).Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if processed != 5 {
		t.Fatalf("exactly-once violated: expected 5 processed events, got %d", processed)
	}
}

func startSource(t *testing.T, ctx context.Context, b *redisstream.Broker,
	pool *pgxpool.Pool, name string, handle consumer.Handler) {
	t.Helper()
	src, err := b.Source(ctx, name)
	if err != nil {
		t.Fatalf("create source %q: %v", name, err)
	}
	go consumer.NewRunner(name, src, pool, handle, slog.Default()).Run(ctx)
}

func cachedAvailable(ctx context.Context, pool *pgxpool.Pool, store, product string) int {
	var n int
	_ = pool.QueryRow(ctx,
		`SELECT available_cached FROM catalog_products WHERE store_id=$1 AND product_id=$2`,
		store, product).Scan(&n)
	return n
}

func mustUpsert(t *testing.T, cat *catalog.Service, ctx context.Context, store, product string, avail int) {
	t.Helper()
	if err := cat.Upsert(ctx, catalog.Product{
		StoreID: store, ProductID: product, Name: product, PriceCents: 999, AvailableCached: avail,
	}); err != nil {
		t.Fatal(err)
	}
}
