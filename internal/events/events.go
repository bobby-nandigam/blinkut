// Package events defines the canonical event envelope and the event-type
// vocabulary shared across the system. Payloads are immutable value types:
// once an event is created its payload is never mutated.
package events

import (
	"encoding/json"
	"time"
)

// Event type names. Consumers switch on these and MUST ignore unknown types.
const (
	InventoryReserved  = "InventoryReserved"
	InventoryConfirmed = "InventoryConfirmed"
	InventoryReleased  = "InventoryReleased"
	InventoryExpired   = "InventoryExpired"

	OrderCreated   = "OrderCreated"
	OrderConfirmed = "OrderConfirmed"
	OrderCancelled = "OrderCancelled"

	PaymentInitiated = "PaymentInitiated"
	PaymentSucceeded = "PaymentSucceeded"
	PaymentFailed    = "PaymentFailed"

	NotificationRequested = "NotificationRequested"
)

// Envelope is the wire format published to the broker and persisted in the
// outbox. Every field except the two causal links is always present.
type Envelope struct {
	EventID          string          `json:"event_id"`
	EventType        string          `json:"event_type"`
	EventVersion     int             `json:"event_version"`
	OccurredAt       time.Time       `json:"occurred_at"`
	AggregateID      string          `json:"aggregate_id"`
	AggregateVersion int64           `json:"aggregate_version"`
	CorrelationID    string          `json:"correlation_id,omitempty"`
	CausationID      string          `json:"causation_id,omitempty"`
	Payload          json.RawMessage `json:"payload"`
}

// --- Immutable payloads ---

type InventoryChanged struct {
	StoreID       string `json:"store_id"`
	ProductID     string `json:"product_id"`
	ReservationID string `json:"reservation_id,omitempty"`
	Qty           int    `json:"qty"`
	Available     int    `json:"available"`
	Reserved      int    `json:"reserved"`
	Confirmed     int    `json:"confirmed"`
}

type OrderChanged struct {
	OrderID       string `json:"order_id"`
	ReservationID string `json:"reservation_id"`
	StoreID       string `json:"store_id"`
	ProductID     string `json:"product_id"`
	Qty           int    `json:"qty"`
	UserID        string `json:"user_id,omitempty"`
	Status        string `json:"status"`
	AmountCents   int64  `json:"amount_cents"`
}

type PaymentChanged struct {
	OrderID     string `json:"order_id"`
	ProviderRef string `json:"provider_ref"`
	Status      string `json:"status"`
	AmountCents int64  `json:"amount_cents"`
}
