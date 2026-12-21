package checkout

import (
	"errors"
	"io"
	"net/http"

	"github.com/bobby-nandigam/blinkut/internal/auth"
	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
	"github.com/bobby-nandigam/blinkut/internal/platform/metrics"
)

// Middleware wraps a handler (e.g. rate limiting). nil means identity.
type Middleware func(http.HandlerFunc) http.HandlerFunc

type Handler struct {
	svc    *Service
	auth   *auth.Authenticator
	rateMW Middleware
}

func NewHandler(svc *Service, a *auth.Authenticator, rateMW Middleware) *Handler {
	if rateMW == nil {
		rateMW = func(h http.HandlerFunc) http.HandlerFunc { return h }
	}
	return &Handler{svc: svc, auth: a, rateMW: rateMW}
}

func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/checkout", h.auth.RequireUser(h.rateMW(h.checkout)))
	mux.HandleFunc("GET /api/orders/{id}", h.auth.RequireUser(h.orderStatus))
	// The webhook authenticates with an HMAC signature, not a user token.
	mux.HandleFunc("POST /api/payments/webhook", h.webhook)
}

type checkoutRequest struct {
	ReservationID string `json:"reservation_id"`
}

func (h *Handler) checkout(w http.ResponseWriter, r *http.Request) {
	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey == "" {
		httpx.Fail(w, http.StatusBadRequest, "missing_idempotency_key", "Idempotency-Key header is required")
		return
	}
	var req checkoutRequest
	if err := httpx.DecodeJSON(r, &req); err != nil || req.ReservationID == "" {
		httpx.Fail(w, http.StatusBadRequest, "bad_request", "reservation_id is required")
		return
	}

	userID := auth.UserID(r.Context())
	order, status, err := h.svc.Checkout(r.Context(), req.ReservationID, idemKey, userID)
	if err != nil {
		metrics.Checkouts.WithLabelValues("error").Inc()
		writeCheckoutError(w, err)
		return
	}
	metrics.Checkouts.WithLabelValues("ok").Inc()
	httpx.JSON(w, status, order)
}

func (h *Handler) orderStatus(w http.ResponseWriter, r *http.Request) {
	order, err := h.svc.GetOrder(r.Context(), r.PathValue("id"))
	if errors.Is(err, ErrOrderNotFound) {
		httpx.Fail(w, http.StatusNotFound, "not_found", "order not found")
		return
	}
	if err != nil {
		httpx.Fail(w, http.StatusInternalServerError, "internal", "could not load order")
		return
	}
	if userID := auth.UserID(r.Context()); userID != "" && order.UserID != "" && order.UserID != userID {
		httpx.Fail(w, http.StatusForbidden, "forbidden", "not your order")
		return
	}
	httpx.JSON(w, http.StatusOK, order)
}

func (h *Handler) webhook(w http.ResponseWriter, r *http.Request) {
	// Read and verify the exact raw bytes before any JSON decoding, or the HMAC
	// over the body will not match.
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		httpx.Fail(w, http.StatusBadRequest, "bad_request", "could not read body")
		return
	}
	status, herr := h.svc.HandleWebhook(r.Context(), rawBody, r.Header.Get("X-Signature"))
	if status == http.StatusOK {
		httpx.JSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	// Never leak why verification failed.
	code := "webhook_rejected"
	if status == http.StatusBadRequest {
		code = "invalid_webhook"
	}
	_ = herr
	httpx.Fail(w, status, code, "webhook not accepted")
}

func writeCheckoutError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrReservationNotFound):
		httpx.Fail(w, http.StatusNotFound, "reservation_not_found", "reservation not found")
	case errors.Is(err, ErrReservationNotActive):
		httpx.Fail(w, http.StatusConflict, "reservation_not_active", "reservation is not active")
	case errors.Is(err, ErrForbidden):
		httpx.Fail(w, http.StatusForbidden, "forbidden", "reservation does not belong to you")
	case errors.Is(err, ErrIdempotencyConflict):
		httpx.Fail(w, http.StatusConflict, "idempotency_conflict", "idempotency key reused with a different payload")
	case errors.Is(err, ErrInProgress):
		httpx.Fail(w, http.StatusConflict, "in_progress", "an identical request is still being processed")
	case errors.Is(err, ErrPaymentUnavailable):
		httpx.Fail(w, http.StatusBadGateway, "payment_unavailable", "payment provider unavailable")
	default:
		httpx.Fail(w, http.StatusInternalServerError, "internal", "checkout failed")
	}
}
