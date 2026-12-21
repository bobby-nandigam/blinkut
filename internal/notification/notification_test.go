package notification_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/bobby-nandigam/blinkut/internal/events"
	"github.com/bobby-nandigam/blinkut/internal/notification"
	"github.com/bobby-nandigam/blinkut/internal/testdb"
)

func TestNotificationIsIdempotent(t *testing.T) {
	pool := testdb.New(t)
	w := notification.New(pool, slog.Default())
	ctx := context.Background()

	payload, _ := json.Marshal(events.OrderChanged{OrderID: "o1", Status: "CONFIRMED"})
	env := events.Envelope{EventID: "11111111-1111-1111-1111-111111111111",
		EventType: events.OrderConfirmed, Payload: payload}

	for i := 0; i < 3; i++ {
		if err := w.Handle(ctx, env); err != nil {
			t.Fatalf("handle %d: %v", i, err)
		}
	}

	var n int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE event_id=$1`, env.EventID).Scan(&n)
	if n != 1 {
		t.Fatalf("expected exactly 1 notification for a redelivered event, got %d", n)
	}
}

func TestNotificationIgnoresUnknownEvents(t *testing.T) {
	pool := testdb.New(t)
	w := notification.New(pool, slog.Default())
	env := events.Envelope{EventID: "22222222-2222-2222-2222-222222222222",
		EventType: events.InventoryReserved, Payload: []byte(`{}`)}
	if err := w.Handle(context.Background(), env); err != nil {
		t.Fatalf("unknown event should be ignored, got %v", err)
	}
	var n int
	_ = pool.QueryRow(context.Background(), `SELECT count(*) FROM notifications`).Scan(&n)
	if n != 0 {
		t.Fatalf("expected no notification for non-notifiable event, got %d", n)
	}
}
