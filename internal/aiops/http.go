package aiops

import (
	"net/http"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/auth"
	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
)

type Handler struct {
	diag *Diagnoser
	auth *auth.Authenticator
}

func NewHandler(diag *Diagnoser, a *auth.Authenticator) *Handler {
	return &Handler{diag: diag, auth: a}
}

func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /internal/ai/diagnose", h.auth.RequireService(h.diagnose))
}

// diagnose answers an operational question for a point in time.
//
//	GET /internal/ai/diagnose?at=<RFC3339>&window=10m&q=why did checkout errors spike?
//
// at defaults to now, window to 10m.
func (h *Handler) diagnose(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()

	at := time.Now()
	if v := q.Get("at"); v != "" {
		parsed, err := time.Parse(time.RFC3339, v)
		if err != nil {
			httpx.Fail(w, http.StatusBadRequest, "bad_request", "at must be RFC3339")
			return
		}
		at = parsed
	}

	window := 10 * time.Minute
	if v := q.Get("window"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			httpx.Fail(w, http.StatusBadRequest, "bad_request", "window must be a positive duration")
			return
		}
		window = d
	}

	question := q.Get("q")
	if question == "" {
		question = "What happened in this window?"
	}

	diag, err := h.diag.Diagnose(r.Context(), question, at, window)
	if err != nil {
		httpx.Fail(w, http.StatusInternalServerError, "internal", "diagnosis failed")
		return
	}
	httpx.JSON(w, http.StatusOK, diag)
}
