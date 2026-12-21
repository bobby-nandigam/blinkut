// Package aiops is an operations copilot. It answers questions like "why did
// checkout errors spike at 20:03?" by correlating request-level error samples
// with durable business signals (payments, orders, dead letters) around a time
// window. It is deterministic and evidence-based: it never invents incidents or
// numbers, and it is entirely off the transaction path — checkout never calls it.
package aiops

import (
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
)

// ErrorEvent is one request that returned a client/server error. These live in a
// bounded in-memory ring (per API instance) and are the entry point for "what
// happened at time T" — the corroborating cause is then read from the database.
type ErrorEvent struct {
	Time          time.Time `json:"time"`
	Method        string    `json:"method"`
	Route         string    `json:"route"`
	Status        int       `json:"status"`
	CorrelationID string    `json:"correlation_id"`
}

type Recorder struct {
	mu   sync.Mutex
	buf  []ErrorEvent
	next int
	full bool
}

func NewRecorder(size int) *Recorder {
	if size <= 0 {
		size = 4096
	}
	return &Recorder{buf: make([]ErrorEvent, size)}
}

func (r *Recorder) record(ev ErrorEvent) {
	r.mu.Lock()
	r.buf[r.next] = ev
	r.next = (r.next + 1) % len(r.buf)
	if r.next == 0 {
		r.full = true
	}
	r.mu.Unlock()
}

// Between returns recorded errors with Time in [from, to].
func (r *Recorder) Between(from, to time.Time) []ErrorEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []ErrorEvent
	n := r.next
	if r.full {
		n = len(r.buf)
	}
	for i := 0; i < n; i++ {
		ev := r.buf[i]
		if !ev.Time.Before(from) && !ev.Time.After(to) {
			out = append(out, ev)
		}
	}
	return out
}

// AccessLog logs every request as structured JSON and records errors into the
// recorder. It must wrap the router closely so Request.Pattern (the matched
// route) is set by the time it reads it.
func AccessLog(rec *Recorder, log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(sw, r)

		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		dur := time.Since(start)
		corr := httpx.CorrelationID(r.Context())

		log.Info("request",
			"service", "api",
			"operation", route,
			"method", r.Method,
			"status", sw.status,
			"duration_ms", dur.Milliseconds(),
			"request_id", httpx.RequestID(r.Context()),
			"correlation_id", corr,
		)

		if sw.status >= 400 {
			rec.record(ErrorEvent{
				Time: start, Method: r.Method, Route: route,
				Status: sw.status, CorrelationID: corr,
			})
		}
	})
}

type statusWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *statusWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.status = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	w.wroteHeader = true
	return w.ResponseWriter.Write(b)
}
