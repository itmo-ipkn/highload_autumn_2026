package main

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

var increment = redis.NewScript(`
local count = redis.call('INCR', KEYS[1])
if count == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return count
`)

type rateLimiter struct {
	redis  *redis.Client
	limit  int64
	window time.Duration
}

func (l rateLimiter) request(ctx context.Context, key string) (count int64, allowed bool, err error) {
	count, err = increment.Run(ctx, l.redis, []string{key}, int64(l.window/time.Second)).Int64()
	return count, err == nil && count <= l.limit, err
}
