package outbox

import (
	"context"
	"encoding/json"

	"github.com/bobby-nandigam/blinkut/internal/events"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Replay re-publishes persisted events with id > fromID. Because consumers are
// idempotent, replaying is safe; a brand-new consumer group reprocesses the full
// history to rebuild its state. Returns the count and the last id published.
func Replay(ctx context.Context, pool *pgxpool.Pool, pub Publisher, fromID int64, limit int) (int, int64, error) {
	rows, err := pool.Query(ctx, `
		SELECT id, event_id, event_type, event_version, occurred_at, aggregate_id,
		       aggregate_version, COALESCE(correlation_id,''), COALESCE(causation_id,''),
		       partition_key, payload
		  FROM outbox
		 WHERE id > $1
		 ORDER BY id
		 LIMIT $2`, fromID, limit)
	if err != nil {
		return 0, fromID, err
	}
	defer rows.Close()

	var msgs []Message
	last := fromID
	for rows.Next() {
		var (
			id  int64
			env events.Envelope
			key string
		)
		if err := rows.Scan(&id, &env.EventID, &env.EventType, &env.EventVersion,
			&env.OccurredAt, &env.AggregateID, &env.AggregateVersion,
			&env.CorrelationID, &env.CausationID, &key, &env.Payload); err != nil {
			return 0, last, err
		}
		value, _ := json.Marshal(env)
		msgs = append(msgs, Message{Key: key, Value: value})
		last = id
	}
	if err := rows.Err(); err != nil {
		return 0, last, err
	}
	if len(msgs) == 0 {
		return 0, last, nil
	}
	if err := pub.Publish(ctx, msgs); err != nil {
		return 0, fromID, err
	}
	return len(msgs), last, nil
}

// ReplayDeadLetters re-drives unreplayed dead-letter events for one consumer:
// it clears the consumer's dedup claim and re-publishes the event so the
// consumer reprocesses it, then marks the dead letter replayed.
func ReplayDeadLetters(ctx context.Context, pool *pgxpool.Pool, pub Publisher, consumer string, limit int) (int, error) {
	rows, err := pool.Query(ctx, `
		SELECT id, event_id, payload
		  FROM dead_letter_events
		 WHERE consumer = $1 AND replayed_at IS NULL
		 ORDER BY id LIMIT $2`, consumer, limit)
	if err != nil {
		return 0, err
	}
	type dl struct {
		id      int64
		eventID string
		raw     json.RawMessage
	}
	var items []dl
	for rows.Next() {
		var d dl
		if err := rows.Scan(&d.id, &d.eventID, &d.raw); err != nil {
			rows.Close()
			return 0, err
		}
		items = append(items, d)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	for _, d := range items {
		var env events.Envelope
		if err := json.Unmarshal(d.raw, &env); err != nil {
			continue
		}
		if _, err := pool.Exec(ctx,
			`DELETE FROM processed_events WHERE consumer=$1 AND event_id=$2`, consumer, d.eventID); err != nil {
			return 0, err
		}
		if err := pub.Publish(ctx, []Message{{Key: env.AggregateID, Value: d.raw}}); err != nil {
			return 0, err
		}
		if _, err := pool.Exec(ctx,
			`UPDATE dead_letter_events SET replayed_at=now() WHERE id=$1`, d.id); err != nil {
			return 0, err
		}
	}
	return len(items), nil
}
