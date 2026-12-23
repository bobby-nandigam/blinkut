package consumer

import "context"

// Delivery is one message handed to the Runner by a Source. Value is the raw
// event bytes (a JSON-encoded events.Envelope). Ack commits the message so it is
// not redelivered; it is called exactly once, after the Runner has made the
// effect durable (applied, skipped as a duplicate, or dead-lettered). If the
// process dies before Ack, the message stays pending and is redelivered — this
// is the at-least-once guarantee the idempotent handlers rely on.
type Delivery struct {
	Value []byte
	Ack   func(context.Context) error
}

// Source is the broker boundary the Runner depends on. A Kafka reader and a
// Redis Streams group reader both satisfy it, so the consumer is broker-agnostic
// and the broker choice is a deployment decision, not a code change.
type Source interface {
	// Fetch blocks until the next message is available or ctx is cancelled.
	// On ctx cancellation it returns ctx.Err().
	Fetch(ctx context.Context) (Delivery, error)
	Close() error
}
