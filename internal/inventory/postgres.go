package inventory

import (
	"context"
	"errors"
	"fmt"

	"github.com/bobby-nandigam/blinkut/internal/events"
	"github.com/bobby-nandigam/blinkut/internal/outbox"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// emitInventoryEvent records an inventory event in the same transaction as the
// stock change, so state and event commit together (transactional outbox).
func emitInventoryEvent(ctx context.Context, tx pgx.Tx, eventType string, res Reservation, st Stock) error {
	key := st.StoreID + ":" + st.ProductID
	_, err := outbox.Insert(ctx, tx, outbox.Event{
		Type:             eventType,
		AggregateID:      key,
		AggregateVersion: st.Version,
		PartitionKey:     key,
		Payload: events.InventoryChanged{
			StoreID:       st.StoreID,
			ProductID:     st.ProductID,
			ReservationID: res.ID,
			Qty:           res.Qty,
			Available:     st.Available,
			Reserved:      st.Reserved,
			Confirmed:     st.Confirmed,
		},
	})
	return err
}

type PostgresRepo struct {
	pool *pgxpool.Pool
}

func NewPostgresRepo(pool *pgxpool.Pool) *PostgresRepo {
	return &PostgresRepo{pool: pool}
}

// Reserve is the single most correctness-critical operation in the system.
// It never reads stock into the application and decides there; instead the
// conditional UPDATE (available >= qty) and the DB CHECK constraints make
// overselling impossible even under unbounded concurrency.
func (r *PostgresRepo) Reserve(ctx context.Context, storeID, productID, userID string, qty, ttlSeconds int) (Reservation, error) {
	return r.reserveAt(ctx, storeID, productID, userID, qty, ttlSeconds)
}

// reserveAt is the atomic reservation against one specific store. Reserve and
// ReserveNearest both go through it, so the no-oversell guarantee is defined in
// exactly one place.
func (r *PostgresRepo) reserveAt(ctx context.Context, storeID, productID, userID string, qty, ttlSeconds int) (Reservation, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return Reservation{}, err
	}
	defer tx.Rollback(ctx)

	var st Stock
	st.StoreID, st.ProductID = storeID, productID
	err = tx.QueryRow(ctx, `
		UPDATE inventory
		   SET available  = available - $3,
		       reserved   = reserved  + $3,
		       version    = version + 1,
		       updated_at = now()
		 WHERE store_id = $1 AND product_id = $2 AND available >= $3
		RETURNING available, reserved, confirmed, version`,
		storeID, productID, qty).Scan(&st.Available, &st.Reserved, &st.Confirmed, &st.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, r.classifyReserveMiss(ctx, tx, storeID, productID)
	}
	if err != nil {
		return Reservation{}, fmt.Errorf("reserve stock: %w", err)
	}

	res := Reservation{StoreID: storeID, ProductID: productID, Qty: qty, UserID: userID, Status: StatusActive}
	err = tx.QueryRow(ctx, `
		INSERT INTO reservations (store_id, product_id, qty, status, user_id, expires_at)
		VALUES ($1, $2, $3, 'ACTIVE', NULLIF($4,''), now() + make_interval(secs => $5))
		RETURNING id, created_at, expires_at`,
		storeID, productID, qty, userID, ttlSeconds).
		Scan(&res.ID, &res.CreatedAt, &res.ExpiresAt)
	if err != nil {
		return Reservation{}, fmt.Errorf("insert reservation: %w", err)
	}

	if err := emitInventoryEvent(ctx, tx, events.InventoryReserved, res, st); err != nil {
		return Reservation{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Reservation{}, err
	}
	return res, nil
}

func (r *PostgresRepo) classifyReserveMiss(ctx context.Context, tx pgx.Tx, storeID, productID string) error {
	var exists bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM inventory WHERE store_id=$1 AND product_id=$2)`,
		storeID, productID).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return ErrNotFound
	}
	return ErrInsufficientStock
}

func (r *PostgresRepo) Confirm(ctx context.Context, reservationID string) (Reservation, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return Reservation{}, err
	}
	defer tx.Rollback(ctx)

	var res Reservation
	res.ID = reservationID
	res.Status = StatusConfirmed
	// Lazy expiration: expires_at > now() rejects a reservation whose TTL
	// lapsed before payment confirmation arrived.
	err = tx.QueryRow(ctx, `
		UPDATE reservations
		   SET status = 'CONFIRMED'
		 WHERE id = $1 AND status = 'ACTIVE' AND expires_at > now()
		RETURNING store_id, product_id, qty`,
		reservationID).Scan(&res.StoreID, &res.ProductID, &res.Qty)
	if errors.Is(err, pgx.ErrNoRows) {
		// The UPDATE moved no stock. Either the reservation was already
		// CONFIRMED by a previous (possibly crashed-then-redelivered) webhook —
		// which is an idempotent success — or it has lapsed/released, which is
		// a genuine failure. Distinguishing the two is what keeps webhook
		// redelivery from being mistaken for an expired reservation.
		if already, aerr := alreadyConfirmed(ctx, tx, reservationID); aerr != nil {
			return Reservation{}, aerr
		} else if already {
			_ = tx.Commit(ctx)
			return Reservation{ID: reservationID, Status: StatusConfirmed}, nil
		}
		return Reservation{}, ErrNotReservable
	}
	if err != nil {
		return Reservation{}, fmt.Errorf("confirm reservation: %w", err)
	}

	st := Stock{StoreID: res.StoreID, ProductID: res.ProductID}
	if err := tx.QueryRow(ctx, `
		UPDATE inventory
		   SET reserved   = reserved  - $3,
		       confirmed  = confirmed + $3,
		       version    = version + 1,
		       updated_at = now()
		 WHERE store_id = $1 AND product_id = $2
		RETURNING available, reserved, confirmed, version`,
		res.StoreID, res.ProductID, res.Qty).
		Scan(&st.Available, &st.Reserved, &st.Confirmed, &st.Version); err != nil {
		return Reservation{}, fmt.Errorf("move stock to confirmed: %w", err)
	}

	if err := emitInventoryEvent(ctx, tx, events.InventoryConfirmed, res, st); err != nil {
		return Reservation{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Reservation{}, err
	}
	return res, nil
}

func (r *PostgresRepo) Release(ctx context.Context, reservationID string) (Reservation, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return Reservation{}, err
	}
	defer tx.Rollback(ctx)

	var res Reservation
	res.ID = reservationID
	res.Status = StatusReleased
	err = tx.QueryRow(ctx, `
		UPDATE reservations
		   SET status = 'RELEASED'
		 WHERE id = $1 AND status = 'ACTIVE'
		RETURNING store_id, product_id, qty`,
		reservationID).Scan(&res.StoreID, &res.ProductID, &res.Qty)
	if errors.Is(err, pgx.ErrNoRows) {
		// Releasing is idempotent: a reservation already RELEASED or EXPIRED has
		// had its stock restored, so a repeated release is a no-op success.
		// Only a CONFIRMED reservation cannot be released.
		status, serr := statusOf(ctx, tx, reservationID)
		if serr != nil {
			return Reservation{}, serr
		}
		if status == StatusReleased || status == StatusExpired {
			_ = tx.Commit(ctx)
			return Reservation{ID: reservationID, Status: status}, nil
		}
		return Reservation{}, ErrNotReservable
	}
	if err != nil {
		return Reservation{}, fmt.Errorf("release reservation: %w", err)
	}

	st := Stock{StoreID: res.StoreID, ProductID: res.ProductID}
	if err := tx.QueryRow(ctx, `
		UPDATE inventory
		   SET available  = available + $3,
		       reserved   = reserved  - $3,
		       version    = version + 1,
		       updated_at = now()
		 WHERE store_id = $1 AND product_id = $2
		RETURNING available, reserved, confirmed, version`,
		res.StoreID, res.ProductID, res.Qty).
		Scan(&st.Available, &st.Reserved, &st.Confirmed, &st.Version); err != nil {
		return Reservation{}, fmt.Errorf("restore stock: %w", err)
	}

	if err := emitInventoryEvent(ctx, tx, events.InventoryReleased, res, st); err != nil {
		return Reservation{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Reservation{}, err
	}
	return res, nil
}

// ExpireDue flips due ACTIVE reservations to EXPIRED and restores their stock
// in one statement. SKIP LOCKED means it never blocks a concurrent Confirm:
// a reservation being confirmed is locked and simply skipped this pass.
func (r *PostgresRepo) ExpireDue(ctx context.Context, limit int) (int, error) {
	var n int
	err := r.pool.QueryRow(ctx, `
		WITH due AS (
			SELECT id, store_id, product_id, qty
			  FROM reservations
			 WHERE status = 'ACTIVE' AND expires_at <= now()
			 ORDER BY expires_at
			 LIMIT $1
			 FOR UPDATE SKIP LOCKED
		),
		flipped AS (
			UPDATE reservations r SET status = 'EXPIRED'
			  FROM due WHERE r.id = due.id
			RETURNING due.store_id, due.product_id, due.qty
		),
		restore AS (
			SELECT store_id, product_id, SUM(qty) AS q
			  FROM flipped GROUP BY store_id, product_id
		),
		upd AS (
			UPDATE inventory i
			   SET available  = i.available + r.q,
			       reserved   = i.reserved  - r.q,
			       version    = i.version + 1,
			       updated_at = now()
			  FROM restore r
			 WHERE i.store_id = r.store_id AND i.product_id = r.product_id
			RETURNING i.store_id, i.product_id, r.q AS expired_qty,
			          i.available, i.reserved, i.confirmed, i.version
		),
		emit AS (
			-- One InventoryExpired event per affected product, committed in the
			-- same transaction as the stock restoration (transactional outbox).
			INSERT INTO outbox (event_id, event_type, event_version, aggregate_id,
			                    aggregate_version, partition_key, payload)
			SELECT gen_random_uuid(), 'InventoryExpired', 1,
			       store_id || ':' || product_id, version,
			       store_id || ':' || product_id,
			       jsonb_build_object(
			         'store_id', store_id, 'product_id', product_id,
			         'qty', expired_qty, 'available', available,
			         'reserved', reserved, 'confirmed', confirmed)
			  FROM upd
		)
		SELECT (SELECT count(*) FROM flipped)`,
		limit).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("expire due: %w", err)
	}
	return n, nil
}

func alreadyConfirmed(ctx context.Context, tx pgx.Tx, id string) (bool, error) {
	status, err := statusOf(ctx, tx, id)
	if err != nil {
		return false, err
	}
	return status == StatusConfirmed, nil
}

func statusOf(ctx context.Context, tx pgx.Tx, id string) (Status, error) {
	var status Status
	err := tx.QueryRow(ctx, `SELECT status FROM reservations WHERE id = $1`, id).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	return status, err
}

func (r *PostgresRepo) GetReservation(ctx context.Context, id string) (Reservation, error) {
	var res Reservation
	var userID *string
	err := r.pool.QueryRow(ctx, `
		SELECT id, store_id, product_id, qty, status, COALESCE(user_id,''), created_at, expires_at
		  FROM reservations WHERE id = $1`, id).
		Scan(&res.ID, &res.StoreID, &res.ProductID, &res.Qty, &res.Status, &userID, &res.CreatedAt, &res.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, ErrNotFound
	}
	if err != nil {
		return Reservation{}, err
	}
	if userID != nil {
		res.UserID = *userID
	}
	return res, nil
}

func (r *PostgresRepo) GetStock(ctx context.Context, storeID, productID string) (Stock, error) {
	var s Stock
	err := r.pool.QueryRow(ctx, `
		SELECT store_id, product_id, total, available, reserved, confirmed, version
		  FROM inventory WHERE store_id = $1 AND product_id = $2`,
		storeID, productID).
		Scan(&s.StoreID, &s.ProductID, &s.Total, &s.Available, &s.Reserved, &s.Confirmed, &s.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return Stock{}, ErrNotFound
	}
	return s, err
}

// Seed sets absolute available/total for a product. Used only by eval setup.
// It resets reserved/confirmed to zero, so it must not run on a live product.
func (r *PostgresRepo) Seed(ctx context.Context, storeID, productID string, total int) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO inventory (store_id, product_id, total, available, reserved, confirmed)
		VALUES ($1, $2, $3, $3, 0, 0)
		ON CONFLICT (store_id, product_id)
		DO UPDATE SET total = EXCLUDED.total, available = EXCLUDED.total,
		             reserved = 0, confirmed = 0, version = inventory.version + 1,
		             updated_at = now()`,
		storeID, productID, total)
	return err
}
