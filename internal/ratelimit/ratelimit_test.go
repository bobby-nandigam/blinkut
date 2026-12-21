package ratelimit_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/ratelimit"
	"github.com/redis/go-redis/v9"
)

func testClient(t *testing.T) *redis.Client {
	t.Helper()
	url := os.Getenv("TEST_REDIS_URL")
	if url == "" {
		t.Skip("TEST_REDIS_URL not set; skipping")
	}
	opt, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	c := redis.NewClient(opt)
	if err := c.FlushDB(context.Background()).Err(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestBucketAllowsBurstThenDenies(t *testing.T) {
	l := ratelimit.New(testClient(t))
	ctx := context.Background()
	key := "rl:test:u1"

	// capacity 5, rate 1/s: first 5 allowed, 6th denied.
	for i := 0; i < 5; i++ {
		ok, _ := l.Allow(ctx, key, 1, 5)
		if !ok {
			t.Fatalf("request %d within burst should be allowed", i+1)
		}
	}
	ok, retry := l.Allow(ctx, key, 1, 5)
	if ok {
		t.Fatal("6th request beyond burst should be denied")
	}
	if retry <= 0 {
		t.Fatal("denied request should report a positive Retry-After")
	}
}

func TestBucketRefills(t *testing.T) {
	l := ratelimit.New(testClient(t))
	ctx := context.Background()
	key := "rl:test:u2"

	// capacity 1, rate 10/s: exhaust, then ~150ms yields a refill.
	if ok, _ := l.Allow(ctx, key, 10, 1); !ok {
		t.Fatal("first should be allowed")
	}
	if ok, _ := l.Allow(ctx, key, 10, 1); ok {
		t.Fatal("second immediate should be denied")
	}
	time.Sleep(150 * time.Millisecond)
	if ok, _ := l.Allow(ctx, key, 10, 1); !ok {
		t.Fatal("after refill window a token should be available")
	}
}

func TestNilClientFailsOpen(t *testing.T) {
	l := ratelimit.New(nil)
	if ok, _ := l.Allow(context.Background(), "k", 1, 1); !ok {
		t.Fatal("nil client must allow (feature disabled)")
	}
}
