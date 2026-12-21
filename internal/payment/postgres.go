package payment

import (
	"context"
	"errors"
	"fmt"

	"github.com/bobby-nandigam/blinkut/internal/events"
	"github.com/bobby-nandigam/blinkut/internal/outbox"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresRepo struct {
	pool *pgxpool.Pool
}

func NewPostgresRepo(pool *pgxpool.Pool) *PostgresRepo {
	return &PostgresRepo{pool: pool}
}

func (r *PostgresRepo) Create(ctx context.Context, orderID, providerRef string, amountCents int64) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `
		INSERT INTO payments (order_id, provider_ref, status, amount_cents)
		VALUES ($1, $2, 'INITIATED', $3)`,
		orderID, providerRef, amountCents); err != nil {
		return fmt.Errorf("create payment: %w", err)
	}
	if err := emitPaymentEvent(ctx, tx, events.PaymentInitiated, orderID, providerRef, string(StatusInitiated), amountCents); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Settle moves a payment to a terminal status exactly once. The status guard
// (status = 'INITIATED') makes a duplicate webhook a no-op at the DB layer.
// Returns true if this call performed the transition.
func (r *PostgresRepo) Settle(ctx context.Context, providerRef string, status Status) (bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var orderID string
	var amount int64
	err = tx.QueryRow(ctx, `
		UPDATE payments SET status = $2, updated_at = now()
		 WHERE provider_ref = $1 AND status = 'INITIATED'
		RETURNING order_id, amount_cents`,
		providerRef, status).Scan(&orderID, &amount)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil // already settled: idempotent no-op, no duplicate event
	}
	if err != nil {
		return false, fmt.Errorf("settle payment: %w", err)
	}

	eventType := events.PaymentSucceeded
	if status == StatusFailed {
		eventType = events.PaymentFailed
	}
	if err := emitPaymentEvent(ctx, tx, eventType, orderID, providerRef, string(status), amount); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

func emitPaymentEvent(ctx context.Context, tx pgx.Tx, eventType, orderID, providerRef, status string, amountCents int64) error {
	_, err := outbox.Insert(ctx, tx, outbox.Event{
		Type:         eventType,
		AggregateID:  orderID,
		PartitionKey: orderID,
		Payload: events.PaymentChanged{
			OrderID: orderID, ProviderRef: providerRef, Status: status, AmountCents: amountCents,
		},
	})
	return err
}

func (r *PostgresRepo) OrderID(ctx context.Context, providerRef string) (string, error) {
	var orderID string
	err := r.pool.QueryRow(ctx,
		`SELECT order_id FROM payments WHERE provider_ref = $1`, providerRef).Scan(&orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	return orderID, err
}
