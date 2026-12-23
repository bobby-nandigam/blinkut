// Package testdb provides a migrated, truncated PostgreSQL pool for integration
// and concurrency tests. Tests are skipped when TEST_DATABASE_URL is unset so
// `go test ./...` stays green without Docker.
//
// `go test ./...` runs separate test packages in parallel, and they all share
// the one TEST_DATABASE_URL database. To keep that safe without per-package
// databases, New takes a session-level Postgres advisory lock held for the whole
// test, so integration tests across packages run one at a time and no test's
// TRUNCATE ever wipes another's rows mid-flight.
package testdb

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/platform/db"
	"github.com/jackc/pgx/v5/pgxpool"
)

// lockKey is an arbitrary constant shared by every test process so they contend
// on the same advisory lock.
const lockKey = 0x1b11_c047 // "blinkut"

func New(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pool, err := db.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect test db: %v", err)
	}
	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate test db: %v", err)
	}

	// Serialize integration tests across packages: hold a session advisory lock on
	// one dedicated connection for the lifetime of the test.
	conn, err := pool.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire lock conn: %v", err)
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, lockKey); err != nil {
		conn.Release()
		t.Fatalf("advisory lock: %v", err)
	}

	Truncate(t, pool)
	t.Cleanup(func() {
		_, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, lockKey)
		conn.Release()
		pool.Close()
	})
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
