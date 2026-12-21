// Package notification turns order-lifecycle events into (simulated)
// notifications. It is a pure event consumer: it never blocks checkout. Delivery
// is idempotent — one notification per source event id.
package notification

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/bobby-nandigam/blinkut/internal/events"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ConsumerName is this consumer's identity for offset groups and dedup.
const ConsumerName = "notification-worker"

type Worker struct {
	pool *pgxpool.Pool
	log  *slog.Logger
}

func New(pool *pgxpool.Pool, log *slog.Logger) *Worker {
	return &Worker{pool: pool, log: log}
}

// Handle reacts to the lifecycle events that warrant a notification and ignores
// the rest (forward-compatible with unknown types).
func (w *Worker) Handle(ctx context.Context, env events.Envelope) error {
	kind, detail, orderID, ok := w.classify(env)
	if !ok {
		return nil // not a notifiable event
	}

	// event_id is UNIQUE: a redelivered event cannot create a second notification.
	if _, err := w.pool.Exec(ctx, `
		INSERT INTO notifications (event_id, kind, order_id, detail)
		VALUES ($1, $2, NULLIF($3,''), $4)
		ON CONFLICT (event_id) DO NOTHING`,
		env.EventID, kind, orderID, detail); err != nil {
		return fmt.Errorf("record notification: %w", err)
	}
	w.log.Info("notification sent", "kind", kind, "order_id", orderID, "detail", detail)
	return nil
}

func (w *Worker) classify(env events.Envelope) (kind, detail, orderID string, ok bool) {
	switch env.EventType {
	case events.OrderConfirmed:
		o := decodeOrder(env.Payload)
		return "order_confirmed", fmt.Sprintf("Your order %s is confirmed.", o.OrderID), o.OrderID, true
	case events.OrderCancelled:
		o := decodeOrder(env.Payload)
		return "order_cancelled", fmt.Sprintf("Your order %s was cancelled.", o.OrderID), o.OrderID, true
	case events.PaymentFailed:
		var p events.PaymentChanged
		_ = json.Unmarshal(env.Payload, &p)
		return "payment_failed", fmt.Sprintf("Payment for order %s failed.", p.OrderID), p.OrderID, true
	case events.InventoryExpired:
		var i events.InventoryChanged
		_ = json.Unmarshal(env.Payload, &i)
		return "reservation_expired",
			fmt.Sprintf("A reservation for %s/%s expired (%d units returned).", i.StoreID, i.ProductID, i.Qty),
			"", true
	default:
		return "", "", "", false
	}
}

func decodeOrder(p json.RawMessage) events.OrderChanged {
	var o events.OrderChanged
	_ = json.Unmarshal(p, &o)
	return o
}
