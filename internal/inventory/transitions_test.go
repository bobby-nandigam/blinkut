package inventory_test

import (
	"context"
	"testing"

	"github.com/bobby-nandigam/blinkut/internal/inventory"
	"github.com/bobby-nandigam/blinkut/internal/testdb"
)

func newSvc(t *testing.T, ttl int) (*inventory.Service, context.Context) {
	pool := testdb.New(t)
	return inventory.NewService(inventory.NewPostgresRepo(pool), ttl), context.Background()
}

func TestConfirmIsIdempotent(t *testing.T) {
	svc, ctx := newSvc(t, 120)
	mustSeed(t, svc, ctx, 10)
	res, err := svc.Reserve(ctx, "store-1", "product-1", "u1", 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Confirm(ctx, res.ID); err != nil {
		t.Fatalf("first confirm: %v", err)
	}
	// Second confirm (e.g. webhook redelivery) must succeed without moving stock again.
	if _, err := svc.Confirm(ctx, res.ID); err != nil {
		t.Fatalf("second confirm should be idempotent: %v", err)
	}
	s, _ := svc.Stock(ctx, "store-1", "product-1")
	if s.Confirmed != 2 || s.Reserved != 0 || s.Available != 8 {
		t.Fatalf("stock after double confirm wrong: %+v", s)
	}
}

func TestReleaseIsIdempotent(t *testing.T) {
	svc, ctx := newSvc(t, 120)
	mustSeed(t, svc, ctx, 10)
	res, _ := svc.Reserve(ctx, "store-1", "product-1", "u1", 3)

	if _, err := svc.Release(ctx, res.ID); err != nil {
		t.Fatalf("first release: %v", err)
	}
	if _, err := svc.Release(ctx, res.ID); err != nil {
		t.Fatalf("second release should be idempotent: %v", err)
	}
	s, _ := svc.Stock(ctx, "store-1", "product-1")
	if s.Available != 10 || s.Reserved != 0 {
		t.Fatalf("stock not restored exactly once: %+v", s)
	}
}

func TestCannotConfirmExpiredReservation(t *testing.T) {
	svc, ctx := newSvc(t, 0) // immediately expired
	mustSeed(t, svc, ctx, 10)
	res, _ := svc.Reserve(ctx, "store-1", "product-1", "u1", 1)

	if _, err := svc.Confirm(ctx, res.ID); err != inventory.ErrNotReservable {
		t.Fatalf("expected ErrNotReservable confirming lapsed reservation, got %v", err)
	}
}

func TestCannotReleaseConfirmedReservation(t *testing.T) {
	svc, ctx := newSvc(t, 120)
	mustSeed(t, svc, ctx, 10)
	res, _ := svc.Reserve(ctx, "store-1", "product-1", "u1", 1)
	if _, err := svc.Confirm(ctx, res.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Release(ctx, res.ID); err != inventory.ErrNotReservable {
		t.Fatalf("expected ErrNotReservable releasing confirmed reservation, got %v", err)
	}
}

func mustSeed(t *testing.T, svc *inventory.Service, ctx context.Context, n int) {
	t.Helper()
	if err := svc.Seed(ctx, "store-1", "product-1", n); err != nil {
		t.Fatalf("seed: %v", err)
	}
}
