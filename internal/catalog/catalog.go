// Package catalog serves product discovery from a denormalised read model.
// It never calls inventory synchronously on the read path, so listings stay
// available even when inventory is overloaded. available_cached is advisory and
// labelled as such; inventory remains the source of truth for a reservation.
package catalog

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type Product struct {
	StoreID         string `json:"store_id"`
	ProductID       string `json:"product_id"`
	Name            string `json:"name"`
	PriceCents      int64  `json:"price_cents"`
	AvailableCached int    `json:"available_cached"`
}

type Service struct {
	pool     *pgxpool.Pool
	cache    *redis.Client
	cacheTTL time.Duration
}

func NewService(pool *pgxpool.Pool) *Service {
	return &Service{pool: pool}
}

// WithCache enables Redis caching of store listings with the given TTL. Caching
// is advisory: the cached availability is never treated as authoritative stock.
func (s *Service) WithCache(rdb *redis.Client, ttl time.Duration) *Service {
	s.cache = rdb
	s.cacheTTL = ttl
	return s
}

func cacheKey(storeID string) string { return "catalog:store:" + storeID }

func (s *Service) ListByStore(ctx context.Context, storeID string) ([]Product, error) {
	if s.cache != nil {
		if b, err := s.cache.Get(ctx, cacheKey(storeID)).Bytes(); err == nil {
			var cached []Product
			if json.Unmarshal(b, &cached) == nil {
				return cached, nil
			}
		}
	}
	products, err := s.loadFromDB(ctx, storeID)
	if err != nil {
		return nil, err
	}
	if s.cache != nil {
		if b, err := json.Marshal(products); err == nil {
			_ = s.cache.Set(ctx, cacheKey(storeID), b, s.cacheTTL).Err()
		}
	}
	return products, nil
}

func (s *Service) loadFromDB(ctx context.Context, storeID string) ([]Product, error) {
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
	if err == nil {
		s.invalidate(ctx, p.StoreID)
	}
	return err
}

func (s *Service) invalidate(ctx context.Context, storeID string) {
	if s.cache != nil {
		_ = s.cache.Del(ctx, cacheKey(storeID)).Err()
	}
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
