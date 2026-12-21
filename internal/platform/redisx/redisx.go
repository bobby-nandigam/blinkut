// Package redisx owns the Redis client. Redis backs rate limiting, the waiting
// room, and catalog caching — never inventory correctness, which stays in
// PostgreSQL. If Redis is unavailable these features degrade, they do not
// corrupt state.
package redisx

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

func Connect(ctx context.Context, url string) (*redis.Client, error) {
	opt, err := redis.ParseURL(url)
	if err != nil {
		return nil, err
	}
	client := redis.NewClient(opt)
	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		return nil, err
	}
	return client, nil
}
