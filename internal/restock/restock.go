// Package restock turns recent sales velocity into restock suggestions (bonus
// feature). It is a read-only analytics endpoint on the internal API, guarded by
// the service token: it reads confirmed-order velocity and current stock and
// projects which (store, product) pairs will run out first.
package restock

import (
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/auth"
	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Service struct {
	pool *pgxpool.Pool
	auth *auth.Authenticator
}

func New(pool *pgxpool.Pool, a *auth.Authenticator) *Service {
	return &Service{pool: pool, auth: a}
}

func (s *Service) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /internal/restock", s.auth.RequireService(s.suggest))
}

// Suggestion is one restock recommendation. SuggestedQty covers the horizon at
// the observed rate, net of what is already available.
type Suggestion struct {
	StoreID          string   `json:"store_id"`
	ProductID        string   `json:"product_id"`
	Available        int      `json:"available"`
	SoldInWindow     int      `json:"sold_in_window"`
	RatePerMin       float64  `json:"rate_per_min"`
	MinutesToStock   *float64 `json:"minutes_to_stockout,omitempty"`
	SuggestedRestock int      `json:"suggested_restock"`
	Reason           string   `json:"reason"`
}

func (s *Service) suggest(w http.ResponseWriter, r *http.Request) {
	windowMin := clampInt(queryInt(r, "window_min", 60), 1, 24*60)
	horizonMin := clampInt(queryInt(r, "horizon_min", 60), 1, 24*60)

	rows, err := s.pool.Query(r.Context(), `
		WITH sales AS (
			SELECT store_id, product_id, COALESCE(SUM(qty),0) AS sold
			  FROM orders
			 WHERE status = 'CONFIRMED' AND updated_at >= now() - make_interval(mins => $1)
			 GROUP BY store_id, product_id
		)
		SELECT i.store_id, i.product_id, i.available, COALESCE(sa.sold, 0)
		  FROM inventory i
		  LEFT JOIN sales sa ON sa.store_id = i.store_id AND sa.product_id = i.product_id
		 ORDER BY i.store_id, i.product_id`, windowMin)
	if err != nil {
		httpx.Fail(w, http.StatusInternalServerError, "internal", "could not compute velocity")
		return
	}
	defer rows.Close()

	out := make([]Suggestion, 0)
	for rows.Next() {
		var sg Suggestion
		if err := rows.Scan(&sg.StoreID, &sg.ProductID, &sg.Available, &sg.SoldInWindow); err != nil {
			httpx.Fail(w, http.StatusInternalServerError, "internal", "scan velocity")
			return
		}
		sg.RatePerMin = round2(float64(sg.SoldInWindow) / float64(windowMin))
		switch {
		case sg.RatePerMin <= 0:
			sg.SuggestedRestock = 0
			sg.Reason = "no recent sales; no restock suggested"
		default:
			ttl := float64(sg.Available) / sg.RatePerMin
			ttl = round2(ttl)
			sg.MinutesToStock = &ttl
			need := int(math.Ceil(sg.RatePerMin*float64(horizonMin))) - sg.Available
			if need < 0 {
				need = 0
			}
			sg.SuggestedRestock = need
			if need > 0 {
				sg.Reason = "projected to sell out within the horizon at the current rate"
			} else {
				sg.Reason = "stock covers the horizon at the current rate"
			}
		}
		out = append(out, sg)
	}
	if err := rows.Err(); err != nil {
		httpx.Fail(w, http.StatusInternalServerError, "internal", "read velocity")
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{
		"window_min":  windowMin,
		"horizon_min": horizonMin,
		"as_of":       time.Now().UTC(),
		"suggestions": out,
	})
}

func queryInt(r *http.Request, key string, def int) int {
	if v := r.URL.Query().Get(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func round2(f float64) float64 { return math.Round(f*100) / 100 }
