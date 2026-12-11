package ratelimiter

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var fixedWindowScript = redis.NewScript(`
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])

local count = redis.call("INCR", key)

if count == 1 then
    redis.call("EXPIRE", key, window)
end

local ttl = redis.call("TTL", key)

if count > limit then
    return {0, count, ttl}
end

return {1, count, ttl}
`)

type Result struct {
	Allowed bool
	Count   int64
	Ttl     time.Duration
}

type RateLimiter struct {
	client *redis.Client
	limit  int64
	window int64
}

func NewRateLimiter(client *redis.Client, limit, window int64) *RateLimiter {
	return &RateLimiter{
		client: client,
		limit:  limit,
		window: window,
	}
}

func (rl *RateLimiter) GetLimit() int64 {
	return rl.limit
}

func (rl *RateLimiter) GetWindow() int64 {
	return rl.window
}

func (rl *RateLimiter) Allow(ctx context.Context, host string) (Result, error) {
	if host == "" {
		return Result{}, fmt.Errorf("host is empty")
	}

	windowStart := time.Now().Unix() / rl.window * rl.window
	key := fmt.Sprintf("rl:%s:%d", host, windowStart)

	result, err := fixedWindowScript.Run(
		ctx,
		rl.client,
		[]string{key},
		rl.limit,
		rl.window,
	).Int64Slice()
	if err != nil {
		return Result{}, fmt.Errorf("rate limit script: %w", err)
	}

	if len(result) != 3 {
		return Result{}, fmt.Errorf("unexpected Lua result length: got %d, want 3", len(result))
	}

	if result[0] != 0 && result[0] != 1 {
		return Result{}, fmt.Errorf("invalid Lua status: %d", result[0])
	}

	if result[1] < 0 || result[2] < 0 {
		return Result{}, fmt.Errorf("invalid Lua result: %v", result)
	}

	return Result{
		Allowed: result[0] == 1,
		Count:   result[1],
		Ttl:     time.Duration(result[2]) * time.Second,
	}, nil
}
