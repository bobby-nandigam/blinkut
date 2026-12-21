package outbox

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/events"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Message is one record handed to the broker. Key drives partitioning, so all
// events for one aggregate land on the same partition and keep their order.
type Message struct {
	Key   string
	Value []byte
}

// Publisher is the broker boundary. The relay depends on this, not on Kafka.
type Publisher interface {
	Publish(ctx context.Context, msgs []Message) error
}

// Relay polls committed-but-unpublished events in id order and publishes them.
// Running several relays is safe: FOR UPDATE SKIP LOCKED partitions the work.
type Relay struct {
	pool  *pgxpool.Pool
	pub   Publisher
	batch int
	log   *slog.Logger
}

func NewRelay(pool *pgxpool.Pool, pub Publisher, batch int, log *slog.Logger) *Relay {
	return &Relay{pool: pool, pub: pub, batch: batch, log: log}
}

func (r *Relay) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := r.DrainOnce(ctx); err != nil {
				r.log.Error("outbox relay", "error", err)
			}
		}
	}
}

// DrainOnce publishes every currently-unpublished event in id order and returns
// how many it published. Exposed so it can be driven deterministically in tests.
func (r *Relay) DrainOnce(ctx context.Context) (int, error) {
	total := 0
	for {
		n, err := r.publishBatch(ctx)
		if err != nil {
			return total, err
		}
		total += n
		if n < r.batch {
			return total, nil
		}
	}
}

// publishBatch locks a batch of unpublished rows, publishes them, and marks them
// published in the same transaction. If publishing fails the tx rolls back and
// the rows stay unpublished for the next tick (at-least-once).
func (r *Relay) publishBatch(ctx context.Context) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id, event_id, event_type, event_version, occurred_at, aggregate_id,
		       aggregate_version, COALESCE(correlation_id,''), COALESCE(causation_id,''),
		       partition_key, payload
		  FROM outbox
		 WHERE published_at IS NULL
		 ORDER BY id
		 LIMIT $1
		 FOR UPDATE SKIP LOCKED`, r.batch)
	if err != nil {
		return 0, err
	}

	var ids []int64
	var msgs []Message
	for rows.Next() {
		var (
			id  int64
			env events.Envelope
			key string
		)
		if err := rows.Scan(&id, &env.EventID, &env.EventType, &env.EventVersion,
			&env.OccurredAt, &env.AggregateID, &env.AggregateVersion,
			&env.CorrelationID, &env.CausationID, &key, &env.Payload); err != nil {
			rows.Close()
			return 0, err
		}
		value, _ := json.Marshal(env)
		ids = append(ids, id)
		msgs = append(msgs, Message{Key: key, Value: value})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(msgs) == 0 {
		return 0, nil
	}

	if err := r.pub.Publish(ctx, msgs); err != nil {
		return 0, err // rolls back; events remain unpublished
	}

	if _, err := tx.Exec(ctx,
		`UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(msgs), nil
}
