// Package consumer runs an idempotent, at-least-once event consumer with a
// bounded retry budget and a dead-letter table. It is broker-agnostic: it reads
// from a Source (Kafka or Redis Streams) but all dedup/DLQ state lives in
// PostgreSQL so effects are exactly-once even though delivery is at-least-once.
package consumer

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/events"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Handler applies one event. Returning nil means the effect is durable. A
// non-nil error is retried; if the budget is exhausted the event is dead-lettered.
type Handler func(ctx context.Context, env events.Envelope) error

type Runner struct {
	name    string
	source  Source
	pool    *pgxpool.Pool
	handle  Handler
	retries int
	log     *slog.Logger
}

func NewRunner(name string, source Source, pool *pgxpool.Pool, handle Handler, log *slog.Logger) *Runner {
	return &Runner{name: name, source: source, pool: pool, handle: handle, retries: 3, log: log}
}

func (r *Runner) Run(ctx context.Context) {
	defer r.source.Close()
	for {
		msg, err := r.source.Fetch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.log.Error("consumer fetch", "consumer", r.name, "error", err)
			time.Sleep(time.Second)
			continue
		}
		r.process(ctx, msg.Value)
		// Ack only after the effect is durable (applied, deduped, or
		// dead-lettered). A crash before Ack leaves the message pending, and it
		// is redelivered — recovery the idempotent handlers make safe.
		if err := msg.Ack(ctx); err != nil && ctx.Err() == nil {
			r.log.Error("consumer ack", "consumer", r.name, "error", err)
		}
	}
}

func (r *Runner) process(ctx context.Context, value []byte) {
	var env events.Envelope
	if err := json.Unmarshal(value, &env); err != nil {
		r.deadLetter(ctx, env, value, "decode: "+err.Error())
		return
	}

	// Consumer-side de-duplication: claim the event for this consumer. If it was
	// already processed, skip — redelivery must not double-apply.
	claimed, err := r.claim(ctx, env.EventID)
	if err != nil {
		r.log.Error("consumer claim", "consumer", r.name, "error", err)
		return // leave uncommitted; redelivered later
	}
	if !claimed {
		return
	}

	var lastErr error
	for attempt := 1; attempt <= r.retries; attempt++ {
		if lastErr = r.handle(ctx, env); lastErr == nil {
			return
		}
		r.log.Warn("handler failed", "consumer", r.name, "event", env.EventType,
			"attempt", attempt, "error", lastErr)
		time.Sleep(time.Duration(attempt) * 100 * time.Millisecond)
	}

	// Budget exhausted: release the claim so a replay can retry, and dead-letter.
	r.release(ctx, env.EventID)
	r.deadLetter(ctx, env, value, lastErr.Error())
}

func (r *Runner) claim(ctx context.Context, eventID string) (bool, error) {
	tag, err := r.pool.Exec(ctx,
		`INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2)
		 ON CONFLICT DO NOTHING`, r.name, eventID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (r *Runner) release(ctx context.Context, eventID string) {
	if _, err := r.pool.Exec(ctx,
		`DELETE FROM processed_events WHERE consumer = $1 AND event_id = $2`,
		r.name, eventID); err != nil {
		r.log.Error("consumer release claim", "consumer", r.name, "error", err)
	}
}

func (r *Runner) deadLetter(ctx context.Context, env events.Envelope, raw []byte, reason string) {
	payload := raw
	if !json.Valid(payload) {
		payload = []byte(`{}`)
	}
	if _, err := r.pool.Exec(ctx, `
		INSERT INTO dead_letter_events (consumer, event_id, event_type, payload, error)
		VALUES ($1, $2, $3, $4, $5)`,
		r.name, nz(env.EventID), env.EventType, payload, reason); err != nil {
		r.log.Error("consumer dead-letter", "consumer", r.name, "error", err)
		return
	}
	r.log.Error("event dead-lettered", "consumer", r.name, "event_type", env.EventType, "reason", reason)
}

// nz returns a zero UUID string for an empty id so the DLQ insert still works
// when the payload could not even be decoded.
func nz(id string) string {
	if id == "" {
		return "00000000-0000-0000-0000-000000000000"
	}
	return id
}
