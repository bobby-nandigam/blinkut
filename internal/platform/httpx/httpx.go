// Package httpx holds small HTTP helpers shared by every service handler:
// JSON encoding, a typed error response, request-id/correlation propagation,
// and a body-size limit. No business logic lives here.
package httpx

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/bobby-nandigam/blinkut/internal/platform/uuidx"
)

type ctxKey string

const (
	correlationKey ctxKey = "correlation_id"
	requestIDKey   ctxKey = "request_id"
)

// Error is the single shape every error response takes. It never carries a
// stack trace or internal detail to the client.
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func JSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if body != nil {
		_ = json.NewEncoder(w).Encode(body)
	}
}

func Fail(w http.ResponseWriter, status int, code, msg string) {
	JSON(w, status, Error{Code: code, Message: msg})
}

// RetryAfter writes a 429 with a Retry-After header for backpressure/shedding.
func RetryAfter(w http.ResponseWriter, seconds int, msg string) {
	w.Header().Set("Retry-After", itoa(seconds))
	Fail(w, http.StatusTooManyRequests, "rate_limited", msg)
}

// DecodeJSON reads a JSON body that has already been size-limited by middleware.
func DecodeJSON(r *http.Request, dst any) error {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	return dec.Decode(dst)
}

// Middleware assigns a request id, propagates an inbound correlation id (or
// mints one), and bounds the request body.
func Middleware(maxBody int64, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := uuidx.New()
		corr := r.Header.Get("X-Correlation-Id")
		if corr == "" {
			corr = reqID
		}
		w.Header().Set("X-Request-Id", reqID)
		w.Header().Set("X-Correlation-Id", corr)

		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		ctx := context.WithValue(r.Context(), requestIDKey, reqID)
		ctx = context.WithValue(ctx, correlationKey, corr)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// Concurrency bounds the number of in-flight requests through the wrapped
// handler. When the limit is reached it sheds with 429 + Retry-After instead of
// queueing unboundedly and exhausting the database connection pool. A limit of 0
// disables it.
func Concurrency(limit int, next http.Handler) http.Handler {
	if limit <= 0 {
		return next
	}
	sem := make(chan struct{}, limit)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
			next.ServeHTTP(w, r)
		default:
			RetryAfter(w, 1, "server at capacity")
		}
	})
}

func CorrelationID(ctx context.Context) string {
	if v, ok := ctx.Value(correlationKey).(string); ok {
		return v
	}
	return ""
}

func RequestID(ctx context.Context) string {
	if v, ok := ctx.Value(requestIDKey).(string); ok {
		return v
	}
	return ""
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
