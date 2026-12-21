// Package ratelimit is a distributed token-bucket limiter backed by Redis. The
// refill + consume is a single Lua script so concurrent requests across many API
// instances share one correct bucket. If Redis errors, the limiter fails OPEN
// (allows the request) — availability is preferred over protection here because
// the database still enforces no-oversell regardless.
package ratelimit

import (
	"context"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/auth"
	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
	"github.com/redis/go-redis/v9"
)

// bucket: refill at `rate`/sec up to `capacity`, consume 1. Returns {allowed, retry_after_ms}.
var script = redis.NewScript(`
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil then tokens = capacity; ts = now end
local delta = math.max(0, now - ts) / 1000.0
tokens = math.min(capacity, tokens + delta * rate)
local allowed = 0
local retry = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  retry = math.ceil((1 - tokens) / rate * 1000)
end
redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('EXPIRE', key, math.ceil(capacity / rate) + 1)
return {allowed, retry}
`)

type Limiter struct {
	rdb *redis.Client
}

// New returns a limiter. A nil client yields a pass-through limiter (feature off).
func New(rdb *redis.Client) *Limiter { return &Limiter{rdb: rdb} }

// Allow consumes one token from the bucket identified by key.
func (l *Limiter) Allow(ctx context.Context, key string, rate, capacity int) (bool, time.Duration) {
	if l.rdb == nil {
		return true, 0
	}
	res, err := script.Run(ctx, l.rdb, []string{key},
		rate, capacity, time.Now().UnixMilli()).Int64Slice()
	if err != nil || len(res) != 2 {
		return true, 0 // fail open
	}
	if res[0] == 1 {
		return true, 0
	}
	return false, time.Duration(res[1]) * time.Millisecond
}

// Rule configures one middleware: a name (bucket namespace), a steady rate per
// second, a burst capacity, and how to derive the identity to limit on.
type Rule struct {
	Name     string
	Rate     int
	Capacity int
	Key      func(*http.Request) string
}

// PerUser keys on the authenticated user id, falling back to IP for unauthenticated routes.
func PerUser(r *http.Request) string {
	if uid := auth.UserID(r.Context()); uid != "" {
		return "u:" + uid
	}
	return "ip:" + clientIP(r)
}

// PerIP keys on the client IP.
func PerIP(r *http.Request) string { return "ip:" + clientIP(r) }

// Wrapper returns a middleware that applies this rule. Handlers take a wrapper
// so routing/middleware composition stays in one place.
func (l *Limiter) Wrapper(rule Rule) func(http.HandlerFunc) http.HandlerFunc {
	return func(next http.HandlerFunc) http.HandlerFunc {
		return l.Middleware(rule, next)
	}
}

func (l *Limiter) Middleware(rule Rule, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := "rl:" + rule.Name + ":" + rule.Key(r)
		ok, retry := l.Allow(r.Context(), key, rule.Rate, rule.Capacity)
		if !ok {
			httpx.RetryAfter(w, seconds(retry), "rate limit exceeded")
			return
		}
		next(w, r)
	}
}

func seconds(d time.Duration) int {
	s := int(d.Round(time.Second) / time.Second)
	if s < 1 {
		return 1
	}
	return s
}

func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		return strings.TrimSpace(strings.Split(xff, ",")[0])
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
