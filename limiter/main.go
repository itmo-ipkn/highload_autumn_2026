package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const loadWorkers = 16

type requestResult struct {
	allowed bool
	err     error
}

func runLoad(ctx context.Context, client *redis.Client, prefix string, users, requestsPerUser int) error {
	total := users * requestsPerUser
	results := make(chan requestResult, loadWorkers)
	start := time.Now()

	for worker := 0; worker < loadWorkers; worker++ {
		go func(worker int) {
			for i := worker; i < total; i += loadWorkers {
				key := prefix + strconv.Itoa(i%users)
				allowed, _, err := allowRequest(ctx, client, key)
				results <- requestResult{allowed: allowed, err: err}
			}
		}(worker)
	}

	var allowed, blocked, failed int
	var firstErr error

	for i := 0; i < total; i++ {
		result := <-results
		switch {
		case result.err != nil:
			failed++
			if firstErr == nil {
				firstErr = result.err
			}
		case result.allowed:
			allowed++
		default:
			blocked++
		}
	}

	elapsed := time.Since(start)
	fmt.Printf("users=%d requests=%d allowed=%d blocked=%d errors=%d\n",
		users, total, allowed, blocked, failed)
	fmt.Printf("elapsed=%s requests_per_second=%.0f\n",
		elapsed.Round(time.Millisecond), float64(total)/elapsed.Seconds())

	return firstErr
}

func checkReset(ctx context.Context, client *redis.Client, key string) error {
	ttl, err := client.PTTL(ctx, key).Result()
	if err != nil {
		return err
	}
	if ttl < 0 {
		return fmt.Errorf("expected an active key with a TTL, got %s", ttl)
	}

	fmt.Printf("remaining_ttl=%s\n", ttl)
	time.Sleep(ttl + 50*time.Millisecond)

	allowed, count, err := allowRequest(ctx, client, key)
	if err != nil {
		return err
	}

	fmt.Printf("after_expiry allowed=%t counter=%d\n", allowed, count)
	if !allowed || count != 1 {
		return fmt.Errorf("expected the first request in a new window to be allowed")
	}
	return nil
}

func main() {
	scenario := flag.String("scenario", "normal", "normal, burst, or reset")
	flag.Parse()

	ctx := context.Background()
	client := redis.NewClient(&redis.Options{
		Addr:       "127.0.0.1:6379",
		MaxRetries: -1,
	})
	defer client.Close()

	if err := client.Ping(ctx).Err(); err != nil {
		log.Fatal(err)
	}

	prefix := fmt.Sprintf("rate:%d:", time.Now().UnixNano())
	fmt.Printf("scenario=%s workers=%d limit=%d window=%ds\n",
		*scenario, loadWorkers, requestLimit, windowSeconds)

	var err error
	switch *scenario {
	case "normal":
		err = runLoad(ctx, client, prefix, 100, 50)
	case "burst", "reset":
		err = runLoad(ctx, client, prefix, 1, 5000)
		if err == nil && *scenario == "reset" {
			err = checkReset(ctx, client, prefix+"0")
		}
	default:
		log.Fatalf("unknown scenario: %s", *scenario)
	}

	if err != nil {
		log.Fatal(err)
	}
}
