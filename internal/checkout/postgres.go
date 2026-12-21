package checkout

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresRepo struct {
	pool *pgxpool.Pool
}

func NewPostgresRepo(pool *pgxpool.Pool) *PostgresRepo {
	return &PostgresRepo{pool: pool}
}

// Claim is the outcome of trying to take ownership of an idempotency key.
type Claim struct {
	New          bool // caller owns the key and must do the work
	Replay       bool // identical completed request: return the stored response
	Conflict     bool // same key, different payload
	InProgress   bool // same key, work not finished yet
	OrderID      string
	ResponseCode int
	ResponseBody json.RawMessage
}

// ClaimIdempotency atomically inserts the key or reports what the prior holder
// did. The PRIMARY KEY on idempotency_keys is the concurrency gate.
func (r *PostgresRepo) ClaimIdempotency(ctx context.Context, key, requestHash string) (Claim, error) {
	tag, err := r.pool.Exec(ctx,
		`INSERT INTO idempotency_keys (key, request_hash) VALUES ($1, $2)
		 ON CONFLICT (key) DO NOTHING`, key, requestHash)
	if err != nil {
		return Claim{}, fmt.Errorf("claim idempotency key: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return Claim{New: true}, nil
	}

	var (
		storedHash string
		orderID    *string
		code       *int
		body       json.RawMessage
	)
	err = r.pool.QueryRow(ctx,
		`SELECT request_hash, order_id, response_code, response_body
		   FROM idempotency_keys WHERE key = $1`, key).
		Scan(&storedHash, &orderID, &code, &body)
	if err != nil {
		return Claim{}, err
	}
	if storedHash != requestHash {
		return Claim{Conflict: true}, nil
	}
	if code == nil {
		return Claim{InProgress: true}, nil
	}
	c := Claim{Replay: true, ResponseCode: *code, ResponseBody: body}
	if orderID != nil {
		c.OrderID = *orderID
	}
	return c, nil
}

// ReleaseIdempotency removes an unfinished claim so a failed attempt does not
// strand the key in the in-progress state forever.
func (r *PostgresRepo) ReleaseIdempotency(ctx context.Context, key string) error {
	_, err := r.pool.Exec(ctx,
		`DELETE FROM idempotency_keys WHERE key = $1 AND response_code IS NULL`, key)
	return err
}

func (r *PostgresRepo) SaveIdempotencyResponse(ctx context.Context, key, orderID string, code int, body []byte) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE idempotency_keys
		    SET order_id = $2, response_code = $3, response_body = $4
		  WHERE key = $1`, key, orderID, code, body)
	return err
}

// ErrDuplicateReservationOrder signals the UNIQUE(reservation_id) guard fired:
// this reservation already has an order.
var ErrDuplicateReservationOrder = errors.New("reservation already has an order")

func (r *PostgresRepo) CreateOrder(ctx context.Context, o Order) (Order, error) {
	err := r.pool.QueryRow(ctx, `
		INSERT INTO orders (reservation_id, store_id, product_id, qty, user_id, status, amount_cents)
		VALUES ($1, $2, $3, $4, NULLIF($5,''), 'PAYMENT_PENDING', $6)
		RETURNING id, created_at`,
		o.ReservationID, o.StoreID, o.ProductID, o.Qty, o.UserID, o.AmountCents).
		Scan(&o.ID, &o.CreatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return Order{}, ErrDuplicateReservationOrder
		}
		return Order{}, fmt.Errorf("create order: %w", err)
	}
	o.Status = StatusPaymentPending
	return o, nil
}

func (r *PostgresRepo) GetOrder(ctx context.Context, id string) (Order, error) {
	var o Order
	var userID *string
	err := r.pool.QueryRow(ctx, `
		SELECT id, reservation_id, store_id, product_id, qty, COALESCE(user_id,''), status, amount_cents, created_at
		  FROM orders WHERE id = $1`, id).
		Scan(&o.ID, &o.ReservationID, &o.StoreID, &o.ProductID, &o.Qty, &userID, &o.Status, &o.AmountCents, &o.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, ErrOrderNotFound
	}
	if err != nil {
		return Order{}, err
	}
	if userID != nil {
		o.UserID = *userID
	}
	return o, nil
}

func (r *PostgresRepo) GetOrderByReservation(ctx context.Context, reservationID string) (Order, error) {
	var id string
	err := r.pool.QueryRow(ctx, `SELECT id FROM orders WHERE reservation_id = $1`, reservationID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, ErrOrderNotFound
	}
	if err != nil {
		return Order{}, err
	}
	return r.GetOrder(ctx, id)
}

// TransitionOrder moves an order to `to` only from one of `from`. Returns true
// if this call performed the transition (guards against invalid/duplicate moves).
func (r *PostgresRepo) TransitionOrder(ctx context.Context, orderID string, to OrderStatus, from ...OrderStatus) (bool, error) {
	fromStr := make([]string, len(from))
	for i, s := range from {
		fromStr[i] = string(s)
	}
	tag, err := r.pool.Exec(ctx,
		`UPDATE orders SET status = $2, updated_at = now()
		  WHERE id = $1 AND status = ANY($3)`,
		orderID, string(to), fromStr)
	if err != nil {
		return false, fmt.Errorf("transition order: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// MarkWebhookProcessed records an event_id for de-duplication. Returns true if
// this is the first time the event is seen.
func (r *PostgresRepo) MarkWebhookProcessed(ctx context.Context, eventID string) (bool, error) {
	tag, err := r.pool.Exec(ctx,
		`INSERT INTO processed_webhooks (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, eventID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (r *PostgresRepo) WebhookSeen(ctx context.Context, eventID string) (bool, error) {
	var seen bool
	err := r.pool.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM processed_webhooks WHERE event_id = $1)`, eventID).Scan(&seen)
	return seen, err
}
