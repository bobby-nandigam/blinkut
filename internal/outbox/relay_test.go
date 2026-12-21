package outbox_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	"github.com/bobby-nandigam/blinkut/internal/inventory"
	"github.com/bobby-nandigam/blinkut/internal/outbox"
	"github.com/bobby-nandigam/blinkut/internal/testdb"
)

type capturePublisher struct {
	mu   sync.Mutex
	msgs []outbox.Message
	fail bool
}

func (c *capturePublisher) Publish(_ context.Context, msgs []outbox.Message) error {
	if c.fail {
		return errFail
	}
	c.mu.Lock()
	c.msgs = append(c.msgs, msgs...)
	c.mu.Unlock()
	return nil
}

type sentinel string

func (s sentinel) Error() string { return string(s) }

const errFail = sentinel("publish failed")

// A reservation must write exactly one outbox row in the same transaction.
func TestReserveWritesOutbox(t *testing.T) {
	pool := testdb.New(t)
	inv := inventory.NewService(inventory.NewPostgresRepo(pool), 120)
	ctx := context.Background()
	if err := inv.Seed(ctx, "s1", "p1", 5); err != nil {
		t.Fatal(err)
	}
	if _, err := inv.Reserve(ctx, "s1", "p1", "u1", 1); err != nil {
		t.Fatal(err)
	}

	var count int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM outbox WHERE event_type='InventoryReserved'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected 1 InventoryReserved outbox row, got %d", count)
	}
}

func TestRelayPublishesAndMarks(t *testing.T) {
	pool := testdb.New(t)
	inv := inventory.NewService(inventory.NewPostgresRepo(pool), 120)
	ctx := context.Background()
	_ = inv.Seed(ctx, "s1", "p1", 5)
	_, _ = inv.Reserve(ctx, "s1", "p1", "u1", 1)
	_, _ = inv.Reserve(ctx, "s1", "p1", "u2", 1)

	pub := &capturePublisher{}
	relay := outbox.NewRelay(pool, pub, 10, slog.Default())

	published, err := relay.DrainOnce(ctx)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if published < 2 {
		t.Fatalf("expected >=2 published, got %d", published)
	}
	if len(pub.msgs) < 2 {
		t.Fatalf("publisher received %d messages", len(pub.msgs))
	}

	var unpublished int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&unpublished)
	if unpublished != 0 {
		t.Fatalf("expected 0 unpublished after relay, got %d", unpublished)
	}
}

func TestRelayLeavesUnpublishedOnFailure(t *testing.T) {
	pool := testdb.New(t)
	inv := inventory.NewService(inventory.NewPostgresRepo(pool), 120)
	ctx := context.Background()
	_ = inv.Seed(ctx, "s1", "p1", 5)
	_, _ = inv.Reserve(ctx, "s1", "p1", "u1", 1)

	pub := &capturePublisher{fail: true}
	relay := outbox.NewRelay(pool, pub, 10, slog.Default())
	_, _ = relay.DrainOnce(ctx) // publisher fails; nothing should be marked

	var unpublished int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&unpublished)
	if unpublished == 0 {
		t.Fatal("expected events to remain unpublished when publishing fails")
	}
}
