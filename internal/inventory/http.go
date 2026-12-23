package inventory

import (
	"context"
	"errors"
	"net/http"

	"github.com/bobby-nandigam/blinkut/internal/auth"
	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
	"github.com/bobby-nandigam/blinkut/internal/platform/metrics"
)

// maxReserveQty bounds a single reservation so one request cannot sweep a flash
// sale. Tune per product class if needed.
const maxReserveQty = 10

// Gate is the waiting-room admission control. A nil gate admits everyone.
type Gate interface {
	Enter(ctx context.Context, product string) (token string, ok bool, err error)
	Leave(ctx context.Context, product, token string)
}

// Middleware wraps a handler (e.g. rate limiting). nil means identity.
type Middleware func(http.HandlerFunc) http.HandlerFunc

type Handler struct {
	svc    *Service
	auth   *auth.Authenticator
	gate   Gate
	rateMW Middleware
}

func NewHandler(svc *Service, a *auth.Authenticator, gate Gate, rateMW Middleware) *Handler {
	if rateMW == nil {
		rateMW = identity
	}
	return &Handler{svc: svc, auth: a, gate: gate, rateMW: rateMW}
}

func identity(h http.HandlerFunc) http.HandlerFunc { return h }

func (h *Handler) Register(mux *http.ServeMux) {
	// Order: authenticate (sets user id) -> per-user rate limit -> handler.
	mux.HandleFunc("POST /api/cart/reserve", h.auth.RequireUser(h.rateMW(h.reserve)))
	// Bonus: fulfil from the nearest store with stock when the requested one is out.
	mux.HandleFunc("POST /api/cart/reserve-nearest", h.auth.RequireUser(h.rateMW(h.reserveNearest)))
}

type reserveRequest struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Qty       int    `json:"qty"`
}

func (h *Handler) reserve(w http.ResponseWriter, r *http.Request) {
	var req reserveRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.Fail(w, http.StatusBadRequest, "bad_request", "invalid JSON body")
		return
	}
	if req.StoreID == "" || req.ProductID == "" {
		httpx.Fail(w, http.StatusBadRequest, "bad_request", "store_id and product_id are required")
		return
	}
	if req.Qty <= 0 || req.Qty > maxReserveQty {
		httpx.Fail(w, http.StatusBadRequest, "bad_request", "qty must be between 1 and 10")
		return
	}

	// Waiting room: bound concurrent attempts on this product. Shed cleanly if full.
	product := req.StoreID + ":" + req.ProductID
	if h.gate != nil {
		token, ok, err := h.gate.Enter(r.Context(), product)
		if err == nil && !ok {
			metrics.Reservations.WithLabelValues("shed").Inc()
			httpx.RetryAfter(w, 1, "waiting room full for this product; retry shortly")
			return
		}
		defer h.gate.Leave(r.Context(), product, token)
	}

	userID := auth.UserID(r.Context())
	res, err := h.svc.Reserve(r.Context(), req.StoreID, req.ProductID, userID, req.Qty)
	switch {
	case errors.Is(err, ErrInsufficientStock):
		metrics.Reservations.WithLabelValues("insufficient").Inc()
		httpx.Fail(w, http.StatusConflict, "insufficient_stock", "not enough stock available")
		return
	case errors.Is(err, ErrNotFound):
		metrics.Reservations.WithLabelValues("not_found").Inc()
		httpx.Fail(w, http.StatusNotFound, "not_found", "product not found")
		return
	case err != nil:
		metrics.Reservations.WithLabelValues("error").Inc()
		httpx.Fail(w, http.StatusInternalServerError, "internal", "could not reserve")
		return
	}
	metrics.Reservations.WithLabelValues("success").Inc()
	httpx.JSON(w, http.StatusOK, map[string]string{"reservation_id": res.ID})
}

// reserveNearest reserves at the requested store, else the nearest store that
// has stock, reporting which store fulfilled it. It keeps the same auth, rate
// limiting and waiting-room admission as reserve; only the fallback differs.
func (h *Handler) reserveNearest(w http.ResponseWriter, r *http.Request) {
	var req reserveRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.Fail(w, http.StatusBadRequest, "bad_request", "invalid JSON body")
		return
	}
	if req.StoreID == "" || req.ProductID == "" {
		httpx.Fail(w, http.StatusBadRequest, "bad_request", "store_id and product_id are required")
		return
	}
	if req.Qty <= 0 || req.Qty > maxReserveQty {
		httpx.Fail(w, http.StatusBadRequest, "bad_request", "qty must be between 1 and 10")
		return
	}

	// Admission is scoped to the product so a hot product is bounded across stores.
	product := req.ProductID
	if h.gate != nil {
		token, ok, err := h.gate.Enter(r.Context(), product)
		if err == nil && !ok {
			metrics.Reservations.WithLabelValues("shed").Inc()
			httpx.RetryAfter(w, 1, "waiting room full for this product; retry shortly")
			return
		}
		defer h.gate.Leave(r.Context(), product, token)
	}

	userID := auth.UserID(r.Context())
	res, store, err := h.svc.ReserveNearest(r.Context(), req.StoreID, req.ProductID, userID, req.Qty)
	switch {
	case errors.Is(err, ErrInsufficientStock):
		metrics.Reservations.WithLabelValues("insufficient").Inc()
		httpx.Fail(w, http.StatusConflict, "insufficient_stock", "no store near you has enough stock")
		return
	case errors.Is(err, ErrNotFound):
		metrics.Reservations.WithLabelValues("not_found").Inc()
		httpx.Fail(w, http.StatusNotFound, "not_found", "product not found")
		return
	case err != nil:
		metrics.Reservations.WithLabelValues("error").Inc()
		httpx.Fail(w, http.StatusInternalServerError, "internal", "could not reserve")
		return
	}
	metrics.Reservations.WithLabelValues("success").Inc()
	httpx.JSON(w, http.StatusOK, map[string]any{
		"reservation_id":      res.ID,
		"store_id":            store,
		"fulfilled_by":        store,
		"fulfilled_elsewhere": store != req.StoreID,
	})
}
