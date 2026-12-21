// Package outbox implements the transactional outbox. Business state and the
// event describing it are written in ONE transaction (Insert takes the caller's
// tx), and a separate relay publishes committed events to the broker. This is
// why we never "update state and publish" as two operations that can diverge.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/bobby-nandigam/blinkut/internal/platform/uuidx"
	"github.com/jackc/pgx/v5"
)

// Event is what a business transaction records. event_id and occurred_at are
// assigned on insert.
type Event struct {
	Type             string
	Version          int
	AggregateID      string
	AggregateVersion int64
	PartitionKey     string
	CorrelationID    string
	CausationID      string
	Payload          any
}

// Insert writes one event inside the caller's transaction. It returns the
// generated event_id so the caller can use it as a causation id downstream.
func Insert(ctx context.Context, tx pgx.Tx, e Event) (string, error) {
	if e.Version == 0 {
		e.Version = 1
	}
	if e.PartitionKey == "" {
		e.PartitionKey = e.AggregateID
	}
	payload, err := json.Marshal(e.Payload)
	if err != nil {
		return "", fmt.Errorf("marshal payload: %w", err)
	}
	id := uuidx.New()
	_, err = tx.Exec(ctx, `
		INSERT INTO outbox (event_id, event_type, event_version, aggregate_id,
		                    aggregate_version, partition_key, correlation_id,
		                    causation_id, payload)
		VALUES ($1,$2,$3,$4,$5,$6,NULLIF($7,''),NULLIF($8,''),$9)`,
		id, e.Type, e.Version, e.AggregateID, e.AggregateVersion, e.PartitionKey,
		e.CorrelationID, e.CausationID, payload)
	if err != nil {
		return "", fmt.Errorf("insert outbox: %w", err)
	}
	return id, nil
}
