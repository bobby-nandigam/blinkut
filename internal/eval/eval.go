// Package eval exposes POST /api/eval/setup for automated evaluation. It is
// registered only when EVAL_ENABLED is true, so it can never run in production
// by accident. It seeds stock, creates users, and returns usable tokens.
package eval

import (
	"context"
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

	users, err := s.createUsers(ctx, req.Users)
	if err != nil {
		httpx.Fail(w, http.StatusInternalServerError, "internal", "could not create users")
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"users": users})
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
