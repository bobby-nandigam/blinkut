// Package eval exposes POST /api/eval/setup for automated evaluation. It is
// registered only when EVAL_ENABLED is true, so it can never run in production
// by accident. It seeds stock, creates users, and returns usable tokens.
package eval

import (
	"context"
	"hash/fnv"
	"net/http"

	"github.com/bobby-nandigam/blinkut/internal/auth"
	"github.com/bobby-nandigam/blinkut/internal/catalog"
	"github.com/bobby-nandigam/blinkut/internal/inventory"
	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Service struct {
	pool    *pgxpool.Pool
	inv     *inventory.Service
	catalog *catalog.Service
	auth    *auth.Authenticator
	price   int64
}

func NewService(pool *pgxpool.Pool, inv *inventory.Service, cat *catalog.Service, a *auth.Authenticator, unitPriceCents int64) *Service {
	return &Service{pool: pool, inv: inv, catalog: cat, auth: a, price: unitPriceCents}
}

func (s *Service) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/eval/setup", s.handleSetup)
}

type setupRequest struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Stock     int    `json:"stock"`
	Users     int    `json:"users"`
	// Optional store coordinates for the nearest-store bonus. When omitted, a
	// deterministic location is derived from store_id so distinct stores still get
	// distinct positions. The automated eval never sends these; they are ignored
	// by everything except nearest-store fulfilment.
	Lat *float64 `json:"lat,omitempty"`
	Lon *float64 `json:"lon,omitempty"`
}

type userToken struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

func (s *Service) handleSetup(w http.ResponseWriter, r *http.Request) {
	var req setupRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.Fail(w, http.StatusBadRequest, "bad_request", "invalid JSON body")
		return
	}
	if req.StoreID == "" || req.ProductID == "" || req.Stock < 0 || req.Users <= 0 {
		httpx.Fail(w, http.StatusBadRequest, "bad_request", "store_id, product_id, stock>=0 and users>0 are required")
		return
	}

	ctx := r.Context()
	if err := s.inv.Seed(ctx, req.StoreID, req.ProductID, req.Stock); err != nil {
		httpx.Fail(w, http.StatusInternalServerError, "internal", "could not seed stock")
		return
	}
	if err := s.catalog.Upsert(ctx, catalog.Product{
		StoreID: req.StoreID, ProductID: req.ProductID,
		Name: req.ProductID, PriceCents: s.price, AvailableCached: req.Stock,
	}); err != nil {
		httpx.Fail(w, http.StatusInternalServerError, "internal", "could not seed catalog")
		return
	}

	// Record the store location (for nearest-store fulfilment). Best-effort: a
	// failure here must not fail eval setup, which the automated tests depend on.
	lat, lon := storeCoords(req)
	if err := s.inv.UpsertStore(ctx, req.StoreID, req.StoreID, lat, lon); err != nil {
		// non-fatal
		_ = err
	}

	users, err := s.createUsers(ctx, req.Users)
	if err != nil {
		httpx.Fail(w, http.StatusInternalServerError, "internal", "could not create users")
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"users": users})
}

// storeCoords returns the request's coordinates, or a deterministic location
// derived from store_id (spread across a small lat/lon box) when none are given,
// so seeding several stores yields distinct, stable positions to rank by.
func storeCoords(req setupRequest) (lat, lon float64) {
	if req.Lat != nil && req.Lon != nil {
		return *req.Lat, *req.Lon
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(req.StoreID))
	v := h.Sum32()
	// ~0.2° box (~22 km) around a central point; monotonic ranking is all we need.
	lat = 12.90 + float64(v%1000)/1000.0*0.2
	lon = 77.50 + float64((v/1000)%1000)/1000.0*0.2
	return lat, lon
}

func (s *Service) createUsers(ctx context.Context, n int) ([]userToken, error) {
	out := make([]userToken, 0, n)
	for i := 0; i < n; i++ {
		var id string
		if err := s.pool.QueryRow(ctx,
			`INSERT INTO users DEFAULT VALUES RETURNING id`).Scan(&id); err != nil {
			return nil, err
		}
		token, err := s.auth.Issue(id)
		if err != nil {
			return nil, err
		}
		out = append(out, userToken{ID: id, Token: token})
	}
	return out, nil
}
