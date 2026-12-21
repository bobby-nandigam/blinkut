// Package payment is a mock payment provider plus the persistence and signature
// logic for charges. It never confirms inventory or advances orders itself —
// that is the checkout saga's job. This keeps the money boundary isolated.
package payment

import "errors"

type Status string

const (
	StatusInitiated Status = "INITIATED"
	StatusSucceeded Status = "SUCCEEDED"
	StatusFailed    Status = "FAILED"
)

// Outcome tells the mock provider how to behave for a charge, so tests and a
// live demo can exercise success, failure, delay and duplicate delivery.
type Outcome struct {
	Result    Status
	Delay     Delay
	Duplicate bool // deliver the webhook twice
}

type Delay int

const (
	DelayNone  Delay = iota
	DelayShort       // ~200ms, the normal case
	DelayLong        // longer than the reservation TTL, to test lapsed payments
)

// WebhookPayload is the immutable event the provider posts back to us.
type WebhookPayload struct {
	EventID     string `json:"event_id"`
	ProviderRef string `json:"provider_ref"`
	OrderID     string `json:"order_id"`
	Status      Status `json:"status"`
	AmountCents int64  `json:"amount_cents"`
	OccurredAt  string `json:"occurred_at"`
}

var ErrNotFound = errors.New("payment not found")
