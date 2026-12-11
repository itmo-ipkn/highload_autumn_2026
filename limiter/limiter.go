package main

import (
	"context"

	"github.com/redis/go-redis/v9"
)

const (
	requestLimit  = 100
	windowSeconds = 10
)

var incrementCounter = redis.NewScript(`
local count = redis.call('INCR', KEYS[1])
if count == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return count
`)

func allowRequest(ctx context.Context, client *redis.Client, key string) (bool, int64, error) {
	count, err := incrementCounter.Run(ctx, client, []string{key}, windowSeconds).Int64()
	if err != nil {
		return false, 0, err
	}

	return count <= requestLimit, count, nil
}
