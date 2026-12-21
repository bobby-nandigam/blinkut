package catalog_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/bobby-nandigam/blinkut/internal/catalog"
	"github.com/bobby-nandigam/blinkut/internal/events"
	"github.com/bobby-nandigam/blinkut/internal/testdb"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestCatalogProjectionUpdatesAvailability(t *testing.T) {
	pool := testdb.New(t)
	svc := catalog.NewService(pool)
	ctx := context.Background()
	if err := svc.Upsert(ctx, catalog.Product{StoreID: "s1", ProductID: "p1", Name: "p1", PriceCents: 999, AvailableCached: 100}); err != nil {
		t.Fatal(err)
	}

	// A newer inventory event lowers cached availability.
	apply(t, svc, ctx, 90, 5)
	if got := available(t, pool, "s1", "p1"); got != 90 {
		t.Fatalf("expected cached 90, got %d", got)
	}

	// An out-of-order (older version) event must NOT roll the value backwards.
	apply(t, svc, ctx, 999, 2)
	if got := available(t, pool, "s1", "p1"); got != 90 {
		t.Fatalf("out-of-order event changed cached value to %d", got)
	}

	// A newer version applies.
	apply(t, svc, ctx, 80, 6)
	if got := available(t, pool, "s1", "p1"); got != 80 {
		t.Fatalf("expected cached 80, got %d", got)
	}
}

func apply(t *testing.T, svc *catalog.Service, ctx context.Context, avail int, version int64) {
	t.Helper()
	payload, _ := json.Marshal(events.InventoryChanged{StoreID: "s1", ProductID: "p1", Available: avail})
	env := events.Envelope{EventType: events.InventoryConfirmed, AggregateVersion: version, Payload: payload}
	if err := svc.Project(ctx, env); err != nil {
		t.Fatalf("project: %v", err)
	}
}

func available(t *testing.T, pool *pgxpool.Pool, store, product string) int {
	t.Helper()
	var n int
	_ = pool.QueryRow(context.Background(),
		`SELECT available_cached FROM catalog_products WHERE store_id=$1 AND product_id=$2`, store, product).Scan(&n)
	return n
}
