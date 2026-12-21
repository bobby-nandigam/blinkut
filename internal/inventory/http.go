package inventory

import (
	"errors"
	"net/http"

	"github.com/bobby-nandigam/blinkut/internal/auth"
	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
)

// maxReserveQty bounds a single reservation so one request cannot sweep a flash
// sale. Tune per product class if needed.
const maxReserveQty = 10

type Handler struct {
	svc  *Service
	auth *auth.Authenticator
}

func NewHandler(svc *Service, a *auth.Authenticator) *Handler {
	return &Handler{svc: svc, auth: a}
}

func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/cart/reserve", h.auth.RequireUser(h.reserve))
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

	userID := auth.UserID(r.Context())
	res, err := h.svc.Reserve(r.Context(), req.StoreID, req.ProductID, userID, req.Qty)
	switch {
	case errors.Is(err, ErrInsufficientStock):
		httpx.Fail(w, http.StatusConflict, "insufficient_stock", "not enough stock available")
		return
	case errors.Is(err, ErrNotFound):
		httpx.Fail(w, http.StatusNotFound, "not_found", "product not found")
		return
	case err != nil:
		httpx.Fail(w, http.StatusInternalServerError, "internal", "could not reserve")
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]string{"reservation_id": res.ID})
}
