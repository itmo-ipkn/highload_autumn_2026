package main

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var incrWithExpire = redis.NewScript(`
local count = redis.call('INCR', KEYS[1])
if count == 1 then
	redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return count`)

type limiter struct {
	client *redis.Client
	limit  int64
	window time.Duration
}

func (l *limiter) allow(ctx context.Context, user string, now time.Time) (bool, error) {
	key := fmt.Sprintf("ratelimit:%s:%d", user, now.Unix()/int64(l.window.Seconds()))
	count, err := incrWithExpire.Run(ctx, l.client, []string{key}, int(l.window.Seconds())).Int64()
	if err != nil {
		return false, err
	}
	return count <= l.limit, nil
}
