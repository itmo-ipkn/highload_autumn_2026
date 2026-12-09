package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	key    = "lab:leaderboard:load"
	users  = 1000
	rounds = 20
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client := redis.NewClient(&redis.Options{
		Addr: os.Getenv("REDIS_ADDR"), Password: os.Getenv("REDIS_PASSWORD"), MaxRetries: -1,
	})
	defer client.Close()

	if err := client.Del(ctx, key).Err(); err != nil {
		return err
	}
	start := time.Now()
	for round := 1; round <= rounds; round++ {
		_, err := client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
			for user := 1; user <= users; user++ {
				pipe.ZAdd(ctx, key, redis.Z{
					Member: "user:" + strconv.Itoa(user),
					Score:  float64(round*users + user),
				})
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("round %d: %w", round, err)
		}
		top, err := client.ZRevRangeWithScores(ctx, key, 0, 9).Result()
		if err != nil {
			return err
		}
		if len(top) != 10 || top[0].Member != "user:1000" || top[0].Score != float64((round+1)*users) {
			return fmt.Errorf("unexpected leader in round %d: %v", round, top)
		}
		if round%5 == 0 {
			fmt.Printf("round=%d ZADD=%d leader=%s score=%.0f\n", round, round*users, top[0].Member, top[0].Score)
		}
	}
	elapsed := time.Since(start)
	count, err := client.ZCard(ctx, key).Result()
	if err != nil {
		return err
	}
	if count != users {
		return fmt.Errorf("expected %d users, got %d", users, count)
	}
	for user := 1; user <= users; user++ {
		score, err := client.ZScore(ctx, key, "user:"+strconv.Itoa(user)).Result()
		if err != nil {
			return err
		}
		if score != float64(rounds*users+user) {
			return fmt.Errorf("unexpected score for user:%d: %.0f", user, score)
		}
	}
	fmt.Printf("key=%s users=%d ZADD=%d ZREVRANGE=%d errors=0\n", key, count, users*rounds, rounds)
	fmt.Printf("load_time=%s throughput=%.0f commands/sec (pipeline=1000)\n", elapsed, float64(users*rounds+rounds)/elapsed.Seconds())
	fmt.Println("CHECK OK: all 1000 scores and leaders in all 20 rounds")
	return nil
}
