package inventory

import (
	"context"
	"errors"
	"fmt"
)

// UpsertStore records a store's name and coordinates, used by nearest-store
// fulfilment. It is seeded by eval setup; it never affects stock.
func (r *PostgresRepo) UpsertStore(ctx context.Context, storeID, name string, lat, lon float64) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO stores (store_id, name, lat, lon, updated_at)
		VALUES ($1, $2, $3, $4, now())
		ON CONFLICT (store_id) DO UPDATE
		   SET name = EXCLUDED.name, lat = EXCLUDED.lat, lon = EXCLUDED.lon,
		       updated_at = now()`,
		storeID, name, lat, lon)
	return err
}

// ReserveNearest reserves qty of a product, preferring the requested (origin)
// store and otherwise the nearest store that has stock. It returns the
// reservation and the store that actually fulfilled it.
//
// The distance ranking only *orders* candidates; the atomic conditional reserve
// at each store is still the sole correctness guard, so a stale "available" in
// the ranking can never oversell — a candidate that sold out between ranking and
// attempt simply fails and we move to the next.
func (r *PostgresRepo) ReserveNearest(ctx context.Context, originStore, productID, userID string, qty, ttlSeconds, maxCandidates int) (Reservation, string, error) {
	if maxCandidates <= 0 {
		maxCandidates = 5
	}
	candidates, err := r.nearestCandidates(ctx, originStore, productID, qty, maxCandidates)
	if err != nil {
		return Reservation{}, "", err
	}
	// Always attempt the origin first, even if the advisory ranking left it out
	// (e.g. it looked sold out), so a genuinely-out origin still gets one real try.
	ordered := append([]string{originStore}, filterOut(candidates, originStore)...)

	var lastMiss error = ErrInsufficientStock
	for _, store := range ordered {
		res, err := r.reserveAt(ctx, store, productID, userID, qty, ttlSeconds)
		if err == nil {
			return res, store, nil
		}
		if errors.Is(err, ErrInsufficientStock) || errors.Is(err, ErrNotFound) {
			lastMiss = err
			continue // try the next-nearest store
		}
		return Reservation{}, "", err // a real error, not just "no stock here"
	}
	return Reservation{}, "", lastMiss
}

// nearestCandidates returns store_ids holding the product with apparent stock,
// nearest first by squared Euclidean distance from the origin's coordinates.
func (r *PostgresRepo) nearestCandidates(ctx context.Context, originStore, productID string, qty, limit int) ([]string, error) {
	rows, err := r.pool.Query(ctx, `
		WITH origin AS (SELECT lat, lon FROM stores WHERE store_id = $1)
		SELECT i.store_id
		  FROM inventory i
		  LEFT JOIN stores s ON s.store_id = i.store_id
		  LEFT JOIN origin o ON true
		 WHERE i.product_id = $2 AND i.available >= $3
		 ORDER BY (i.store_id <> $1),  -- origin (if present) ranks first
		          CASE WHEN o.lat IS NULL OR s.store_id IS NULL
		               THEN 1e18       -- unknown coords sort last, deterministically
		               ELSE (s.lat - o.lat)^2 + (s.lon - o.lon)^2 END,
		          i.store_id
		 LIMIT $4`, originStore, productID, qty, limit)
	if err != nil {
		return nil, fmt.Errorf("nearest candidates: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func filterOut(ids []string, drop string) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if id != drop {
			out = append(out, id)
		}
	}
	return out
}
