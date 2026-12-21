package waitingroom_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/waitingroom"
	"github.com/redis/go-redis/v9"
)

func testClient(t *testing.T) *redis.Client {
	t.Helper()
	url := os.Getenv("TEST_REDIS_URL")
	if url == "" {
		t.Skip("TEST_REDIS_URL not set; skipping")
	}
	opt, _ := redis.ParseURL(url)
	c := redis.NewClient(opt)
	if err := c.FlushDB(context.Background()).Err(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestAdmitsUpToMaxThenSheds(t *testing.T) {
	room := waitingroom.New(testClient(t), 3, 5*time.Second)
	ctx := context.Background()

	var tokens []string
	for i := 0; i < 3; i++ {
		tok, ok, err := room.Enter(ctx, "s:p")
		if err != nil || !ok {
			t.Fatalf("admit %d should succeed: ok=%v err=%v", i, ok, err)
		}
		tokens = append(tokens, tok)
	}
	if _, ok, _ := room.Enter(ctx, "s:p"); ok {
		t.Fatal("4th concurrent attempt should be shed")
	}

	// Freeing a slot admits the next.
	room.Leave(ctx, "s:p", tokens[0])
	if _, ok, _ := room.Enter(ctx, "s:p"); !ok {
		t.Fatal("after Leave a slot should be free")
	}
}

func TestStaleHoldersExpire(t *testing.T) {
	// Short hold TTL: admitted slots self-release so a crashed holder cannot
	// occupy a slot forever.
	room := waitingroom.New(testClient(t), 1, 150*time.Millisecond)
	ctx := context.Background()

	if _, ok, _ := room.Enter(ctx, "s:p"); !ok {
		t.Fatal("first admit should succeed")
	}
	if _, ok, _ := room.Enter(ctx, "s:p"); ok {
		t.Fatal("second should be shed while slot held")
	}
	time.Sleep(200 * time.Millisecond)
	if _, ok, _ := room.Enter(ctx, "s:p"); !ok {
		t.Fatal("stale holder should have expired, freeing the slot")
	}
}

func TestNilClientAdmitsEveryone(t *testing.T) {
	room := waitingroom.New(nil, 1, time.Second)
	if _, ok, _ := room.Enter(context.Background(), "s:p"); !ok {
		t.Fatal("nil client must admit (feature disabled)")
	}
}
