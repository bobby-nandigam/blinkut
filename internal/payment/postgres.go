package payment

import (
	"context"
	"errors"
	"fmt"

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
	_, err := r.pool.Exec(ctx, `
		INSERT INTO payments (order_id, provider_ref, status, amount_cents)
		VALUES ($1, $2, 'INITIATED', $3)`,
		orderID, providerRef, amountCents)
	if err != nil {
		return fmt.Errorf("create payment: %w", err)
	}
	return nil
}

// Settle moves a payment to a terminal status exactly once. The status guard
// (status = 'INITIATED') makes a duplicate webhook a no-op at the DB layer.
// Returns true if this call performed the transition.
func (r *PostgresRepo) Settle(ctx context.Context, providerRef string, status Status) (bool, error) {
	tag, err := r.pool.Exec(ctx, `
		UPDATE payments SET status = $2, updated_at = now()
		 WHERE provider_ref = $1 AND status = 'INITIATED'`,
		providerRef, status)
	if err != nil {
		return false, fmt.Errorf("settle payment: %w", err)
	}
	return tag.RowsAffected() == 1, nil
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
