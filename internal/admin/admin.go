// Package admin exposes internal operational endpoints (event replay, DLQ
// inspection and replay). They are guarded by the service token and are not part
// of the customer-facing API.
package admin

import (
	"net/http"
	"strconv"

	"github.com/bobby-nandigam/blinkut/internal/auth"
	"github.com/bobby-nandigam/blinkut/internal/outbox"
	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Handler struct {
	pool *pgxpool.Pool
	pub  outbox.Publisher
	auth *auth.Authenticator
}

func NewHandler(pool *pgxpool.Pool, pub outbox.Publisher, a *auth.Authenticator) *Handler {
	return &Handler{pool: pool, pub: pub, auth: a}
}

func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /internal/replay", h.auth.RequireService(h.replay))
	mux.HandleFunc("GET /internal/dlq", h.auth.RequireService(h.listDLQ))
	mux.HandleFunc("POST /internal/dlq/replay", h.auth.RequireService(h.replayDLQ))
}

func (h *Handler) replay(w http.ResponseWriter, r *http.Request) {
	if h.pub == nil {
		httpx.Fail(w, http.StatusServiceUnavailable, "no_broker", "broker not configured")
		return
	}
	from, _ := strconv.ParseInt(r.URL.Query().Get("from"), 10, 64)
	limit := atoiDefault(r.URL.Query().Get("limit"), 1000)
	n, last, err := outbox.Replay(r.Context(), h.pool, h.pub, from, limit)
	if err != nil {
		httpx.Fail(w, http.StatusInternalServerError, "replay_failed", "could not replay")
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"replayed": n, "last_id": last})
}

func (h *Handler) listDLQ(w http.ResponseWriter, r *http.Request) {
	rows, err := h.pool.Query(r.Context(), `
		SELECT id, consumer, event_type, error, created_at, replayed_at
		  FROM dead_letter_events ORDER BY id DESC LIMIT 100`)
	if err != nil {
		httpx.Fail(w, http.StatusInternalServerError, "internal", "could not list dlq")
		return
	}
	defer rows.Close()
	type row struct {
		ID         int64   `json:"id"`
		Consumer   string  `json:"consumer"`
		EventType  string  `json:"event_type"`
		Error      string  `json:"error"`
		CreatedAt  string  `json:"created_at"`
		ReplayedAt *string `json:"replayed_at"`
	}
	out := make([]row, 0)
	for rows.Next() {
		var x row
		var created, replayed *string
		if err := rows.Scan(&x.ID, &x.Consumer, &x.EventType, &x.Error, &created, &replayed); err != nil {
			httpx.Fail(w, http.StatusInternalServerError, "internal", "scan dlq")
			return
		}
		if created != nil {
			x.CreatedAt = *created
		}
		x.ReplayedAt = replayed
		out = append(out, x)
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"dead_letters": out})
}

func (h *Handler) replayDLQ(w http.ResponseWriter, r *http.Request) {
	if h.pub == nil {
		httpx.Fail(w, http.StatusServiceUnavailable, "no_broker", "broker not configured")
		return
	}
	consumer := r.URL.Query().Get("consumer")
	if consumer == "" {
		httpx.Fail(w, http.StatusBadRequest, "bad_request", "consumer query param required")
		return
	}
	n, err := outbox.ReplayDeadLetters(r.Context(), h.pool, h.pub, consumer, atoiDefault(r.URL.Query().Get("limit"), 100))
	if err != nil {
		httpx.Fail(w, http.StatusInternalServerError, "replay_failed", "could not replay dead letters")
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"replayed": n})
}

func atoiDefault(s string, def int) int {
	if n, err := strconv.Atoi(s); err == nil && n > 0 {
		return n
	}
	return def
}
