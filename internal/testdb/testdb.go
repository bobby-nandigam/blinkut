// Package testdb provides a migrated, truncated PostgreSQL pool for integration
// and concurrency tests. Tests are skipped when TEST_DATABASE_URL is unset so
// `go test ./...` stays green without Docker.
package testdb

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/platform/db"
	"github.com/jackc/pgx/v5/pgxpool"
)

func New(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := db.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect test db: %v", err)
	}
	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate test db: %v", err)
	}
	Truncate(t, pool)
	t.Cleanup(pool.Close)
	return pool
}

func Truncate(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `
		TRUNCATE processed_webhooks, processed_events, dead_letter_events,
		         notifications, outbox, payments, idempotency_keys,
		         orders, reservations, catalog_products, inventory, users
		RESTART IDENTITY CASCADE`)
	if err != nil {
		t.Fatalf("truncate: %v", err)
	}
}
