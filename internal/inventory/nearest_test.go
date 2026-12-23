package inventory_test

import (
	"context"
	"testing"

	"github.com/bobby-nandigam/blinkut/internal/inventory"
	"github.com/bobby-nandigam/blinkut/internal/testdb"
)

// TestReserveNearestFallsBackToNearestStore proves the bonus: when the requested
// store is out, the reservation is fulfilled by the nearest store that has stock,
// and that store is reported back. It also confirms the ranking is by distance.
func TestReserveNearestFallsBackToNearestStore(t *testing.T) {
	pool := testdb.New(t)
	repo := inventory.NewPostgresRepo(pool)
	ctx := context.Background()

	// Origin has no stock; a near store and a far store both do.
	seedStock(t, repo, "store-a", "p", 0) // origin, sold out
	seedStock(t, repo, "store-b", "p", 5) // near
	seedStock(t, repo, "store-c", "p", 5) // far
	putStore(t, repo, "store-a", 0, 0)
	putStore(t, repo, "store-b", 1, 1) // distance^2 = 2 from origin
	putStore(t, repo, "store-c", 5, 5) // distance^2 = 50 from origin

	// Requested at the sold-out origin -> fulfilled by the nearest store (b).
	res, store, err := repo.ReserveNearest(ctx, "store-a", "p", "u1", 3, 120, 5)
	if err != nil {
		t.Fatalf("reserve nearest: %v", err)
	}
	if store != "store-b" {
		t.Fatalf("expected fulfilment by nearest store-b, got %q", store)
	}
	if res.StoreID != "store-b" {
		t.Fatalf("reservation recorded against %q, want store-b", res.StoreID)
	}

	// Exhaust the near store; the next request should roll to the far store (c).
	if _, _, err := repo.ReserveNearest(ctx, "store-a", "p", "u2", 2, 120, 5); err != nil {
		t.Fatalf("second reserve (drains store-b to 0): %v", err)
	}
	_, store, err = repo.ReserveNearest(ctx, "store-a", "p", "u3", 1, 120, 5)
	if err != nil {
		t.Fatalf("third reserve nearest: %v", err)
	}
	if store != "store-c" {
		t.Fatalf("expected roll-over to store-c, got %q", store)
	}
}

// TestReserveNearestPrefersOriginWhenItHasStock checks the origin wins when it
// can fulfil, even if a nearer-looking store exists.
func TestReserveNearestPrefersOriginWhenItHasStock(t *testing.T) {
	pool := testdb.New(t)
	repo := inventory.NewPostgresRepo(pool)
	ctx := context.Background()

	seedStock(t, repo, "store-a", "p", 10)
	seedStock(t, repo, "store-b", "p", 10)
	putStore(t, repo, "store-a", 0, 0)
	putStore(t, repo, "store-b", 0, 0) // identical coords; origin must still win

	_, store, err := repo.ReserveNearest(ctx, "store-a", "p", "u1", 3, 120, 5)
	if err != nil {
		t.Fatalf("reserve nearest: %v", err)
	}
	if store != "store-a" {
		t.Fatalf("origin with stock should fulfil itself, got %q", store)
	}
}

func seedStock(t *testing.T, repo *inventory.PostgresRepo, store, product string, stock int) {
	t.Helper()
	if err := repo.Seed(context.Background(), store, product, stock); err != nil {
		t.Fatalf("seed %s/%s: %v", store, product, err)
	}
}

func putStore(t *testing.T, repo *inventory.PostgresRepo, store string, lat, lon float64) {
	t.Helper()
	if err := repo.UpsertStore(context.Background(), store, store, lat, lon); err != nil {
		t.Fatalf("upsert store %s: %v", store, err)
	}
}
