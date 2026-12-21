// Package catalog serves product discovery from a denormalised read model.
// It never calls inventory synchronously on the read path, so listings stay
// available even when inventory is overloaded. available_cached is advisory and
// labelled as such; inventory remains the source of truth for a reservation.
package catalog

import (
	"context"
	"net/http"

	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Product struct {
	StoreID         string `json:"store_id"`
	ProductID       string `json:"product_id"`
	Name            string `json:"name"`
	PriceCents      int64  `json:"price_cents"`
	AvailableCached int    `json:"available_cached"`
}

type Service struct {
	pool *pgxpool.Pool
}

func NewService(pool *pgxpool.Pool) *Service {
	return &Service{pool: pool}
}

func (s *Service) ListByStore(ctx context.Context, storeID string) ([]Product, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT store_id, product_id, name, price_cents, available_cached
		  FROM catalog_products WHERE store_id = $1 ORDER BY product_id`, storeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	products := make([]Product, 0)
	for rows.Next() {
		var p Product
		if err := rows.Scan(&p.StoreID, &p.ProductID, &p.Name, &p.PriceCents, &p.AvailableCached); err != nil {
			return nil, err
		}
		products = append(products, p)
	}
	return products, rows.Err()
}

// Upsert refreshes the read model for one product. Called by eval setup now and
// by the inventory-event consumer in P1.
func (s *Service) Upsert(ctx context.Context, p Product) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO catalog_products (store_id, product_id, name, price_cents, available_cached, updated_at)
		VALUES ($1, $2, $3, $4, $5, now())
		ON CONFLICT (store_id, product_id) DO UPDATE
		   SET name = EXCLUDED.name, price_cents = EXCLUDED.price_cents,
		       available_cached = EXCLUDED.available_cached, updated_at = now()`,
		p.StoreID, p.ProductID, p.Name, p.PriceCents, p.AvailableCached)
	return err
}

func (s *Service) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/stores/{storeId}/products", s.handleList)
}

func (s *Service) handleList(w http.ResponseWriter, r *http.Request) {
	storeID := r.PathValue("storeId")
	products, err := s.ListByStore(r.Context(), storeID)
	if err != nil {
		httpx.Fail(w, http.StatusInternalServerError, "internal", "could not list products")
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"store_id": storeID, "products": products})
}
