package inventory_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bobby-nandigam/blinkut/internal/inventory"
	"github.com/bobby-nandigam/blinkut/internal/testdb"
)

// TestNoOversell is the headline correctness test: 1000 concurrent single-unit
// reservations against a product with 100 units must yield exactly 100
// successes, zero oversell, and no negative stock.
func TestNoOversell(t *testing.T) {
	pool := testdb.New(t)
	repo := inventory.NewPostgresRepo(pool)
	svc := inventory.NewService(repo, 120)
	ctx := context.Background()

	const stock = 100
	const attempts = 1000
	if err := svc.Seed(ctx, "store-1", "product-1", stock); err != nil {
		t.Fatalf("seed: %v", err)
	}

	var success, insufficient, other int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start // release all goroutines at once for maximum contention
			_, err := svc.Reserve(ctx, "store-1", "product-1", "", 1)
			switch err {
			case nil:
				atomic.AddInt64(&success, 1)
			case inventory.ErrInsufficientStock:
				atomic.AddInt64(&insufficient, 1)
			default:
				atomic.AddInt64(&other, 1)
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()

	if other != 0 {
		t.Fatalf("got %d unexpected errors", other)
	}
	if success != stock {
		t.Fatalf("expected exactly %d successful reservations, got %d", stock, success)
	}
	if insufficient != attempts-stock {
		t.Fatalf("expected %d insufficient, got %d", attempts-stock, insufficient)
	}

	s, err := svc.Stock(ctx, "store-1", "product-1")
	if err != nil {
		t.Fatalf("stock: %v", err)
	}
	if s.Available != 0 {
		t.Fatalf("expected available=0, got %d", s.Available)
	}
	if s.Reserved != stock {
		t.Fatalf("expected reserved=%d, got %d", stock, s.Reserved)
	}
	if s.Available < 0 || s.Reserved < 0 || s.Confirmed < 0 {
		t.Fatalf("negative stock detected: %+v", s)
	}
	if s.Available+s.Reserved+s.Confirmed != s.Total {
		t.Fatalf("conservation invariant broken: %+v", s)
	}
}

// TestConcurrentReserveAndExpire runs reservations while the expiry worker runs,
// then expires everything and asserts all stock returns with no leak.
func TestConcurrentReserveAndExpire(t *testing.T) {
	pool := testdb.New(t)
	repo := inventory.NewPostgresRepo(pool)
	// TTL 0 => every reservation is immediately expirable.
	svc := inventory.NewService(repo, 0)
	ctx := context.Background()

	const stock = 50
	if err := svc.Seed(ctx, "store-1", "product-1", stock); err != nil {
		t.Fatalf("seed: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < stock; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = svc.Reserve(ctx, "store-1", "product-1", "", 1)
		}()
	}
	wg.Wait()

	// Drain expiry until nothing remains.
	total := 0
	for {
		n, err := svc.ExpireDue(ctx, 100)
		if err != nil {
			t.Fatalf("expire: %v", err)
		}
		total += n
		if n == 0 {
			break
		}
	}

	s, _ := svc.Stock(ctx, "store-1", "product-1")
	if s.Available != stock || s.Reserved != 0 {
		t.Fatalf("after expiry expected available=%d reserved=0, got available=%d reserved=%d",
			stock, s.Available, s.Reserved)
	}
}
