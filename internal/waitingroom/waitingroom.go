// Package waitingroom bounds the number of concurrent reservation attempts
// against a single product, protecting the hot inventory row from a thundering
// herd. Admission is a self-healing sliding window in Redis (a sorted set keyed
// by product, members scored by admit time): stale holders expire automatically,
// so a crashed request can never permanently consume a slot. One request takes
// at most one slot, so admission is fair and never double-counted.
package waitingroom

import (
	"context"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/platform/uuidx"
	"github.com/redis/go-redis/v9"
)

// enter: evict members older than ttl, admit if occupancy < max. {admitted, occupancy}.
var enterScript = redis.NewScript(`
local key = KEYS[1]
local now = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local max = tonumber(ARGV[3])
local token = ARGV[4]
redis.call('ZREMRANGEBYSCORE', key, '-inf', now - ttl)
local occ = redis.call('ZCARD', key)
if occ < max then
  redis.call('ZADD', key, now, token)
  redis.call('PEXPIRE', key, ttl)
  return {1, occ + 1}
end
return {0, occ}
`)

type Room struct {
	rdb       *redis.Client
	max       int
	holdTTLms int64
}

// New returns a waiting room. A nil client admits everyone (feature off).
// holdTTL bounds how long one admission may occupy a slot before it is reclaimed.
func New(rdb *redis.Client, maxConcurrent int, holdTTL time.Duration) *Room {
	return &Room{rdb: rdb, max: maxConcurrent, holdTTLms: holdTTL.Milliseconds()}
}

// Enter tries to admit one attempt for product. On success it returns a token to
// pass to Leave; ok=false means the room is full and the caller should shed (429).
func (r *Room) Enter(ctx context.Context, product string) (token string, ok bool, err error) {
	if r.rdb == nil {
		return "", true, nil
	}
	token = uuidx.New()
	res, err := enterScript.Run(ctx, r.rdb, []string{"wr:" + product},
		time.Now().UnixMilli(), r.holdTTLms, r.max, token).Int64Slice()
	if err != nil {
		return "", true, err // fail open: do not let a Redis blip block a sale
	}
	return token, res[0] == 1, nil
}

// Leave releases the slot. Safe to call even if Enter failed open (no-op).
func (r *Room) Leave(ctx context.Context, product, token string) {
	if r.rdb == nil || token == "" {
		return
	}
	_ = r.rdb.ZRem(ctx, "wr:"+product, token).Err()
}
