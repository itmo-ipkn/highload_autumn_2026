package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
)

type workload struct {
	operations int
	workers    int
	clients    int
	limit      int64
	window     time.Duration
}

type requestResult struct {
	allowed bool
	latency time.Duration
	err     error
}

func main() {
	address := os.Getenv("REDIS_ADDR")
	if address == "" {
		address = "127.0.0.1:6379"
	}
	var config workload
	flag.IntVar(&config.operations, "operations", 10000, "number of rate limit requests")
	flag.IntVar(&config.workers, "workers", 32, "number of concurrent workers")
	flag.IntVar(&config.clients, "clients", 20, "number of distinct rate limit keys")
	flag.Int64Var(&config.limit, "limit", 100, "allowed requests per client and window")
	flag.DurationVar(&config.window, "window", 8*time.Second, "window duration in whole seconds")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, address, config); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, address string, config workload) error {
	if config.workers <= 0 || config.clients <= 0 || config.limit <= 0 || config.operations < max(config.workers, config.clients) {
		return errors.New("operations must be at least the number of workers and clients, and each count and limit must be positive")
	}
	if config.window < time.Second || config.window%time.Second != 0 {
		return errors.New("window must be a positive whole number of seconds")
	}
	client := redis.NewClient(&redis.Options{
		Addr:     address,
		PoolSize: config.workers,
		// A retry after a lost response could charge the same request twice.
		MaxRetries: -1,
	})
	defer client.Close()
	settings, err := client.ConfigGet(ctx, "*").Result()
	if err != nil {
		return fmt.Errorf("read Redis configuration: %w", err)
	}
	if err := increment.Load(ctx, client).Err(); err != nil {
		return fmt.Errorf("load limiter script: %w", err)
	}

	keys := make([]string, config.clients)
	runID := rand.Text()
	for i := range keys {
		keys[i] = fmt.Sprintf("ratelimit:%s:%02d", runID, i)
	}
	limiter := rateLimiter{redis: client, limit: config.limit, window: config.window}
	fmt.Printf("=== 1/3 Concurrent request load ===\n")
	fmt.Printf("Redis %s | appendonly=%s | appendfsync=%s\n", address, settings["appendonly"], settings["appendfsync"])
	memoryBytes, err := strconv.ParseInt(settings["maxmemory"], 10, 64)
	if err != nil {
		return fmt.Errorf("parse Redis maxmemory: %w", err)
	}
	fmt.Printf("maxmemory=%d MiB | maxmemory-policy=%s\n", memoryBytes/(1024*1024), settings["maxmemory-policy"])
	fmt.Printf("Operations: %d | Workers: %d | Clients: %d\n", config.operations, config.workers, config.clients)
	fmt.Printf("Limit per client: %d requests per %s window\n", config.limit, config.window)

	results, elapsed := generateLoad(ctx, config, limiter, keys)
	if err := reportLoad(config, results, elapsed); err != nil {
		return err
	}
	persistence, err := client.Info(ctx, "persistence").Result()
	if err != nil {
		return fmt.Errorf("read AOF status: %w", err)
	}
	for line := range strings.SplitSeq(persistence, "\r\n") {
		if strings.HasPrefix(line, "aof_current_size:") || strings.HasPrefix(line, "aof_last_write_status:") {
			fmt.Println(line)
		}
	}
	fmt.Println()
	wantCount := int64((config.operations-1)/config.clients + 1)
	return demonstrateExpiry(ctx, limiter, keys[0], wantCount)
}

func generateLoad(ctx context.Context, config workload, limiter rateLimiter, keys []string) ([]requestResult, time.Duration) {
	results := make([]requestResult, config.operations)
	start := make(chan struct{})
	var group sync.WaitGroup
	for worker := range config.workers {
		group.Go(func() {
			<-start
			for i := worker; i < len(results); i += config.workers {
				started := time.Now()
				_, allowed, err := limiter.request(ctx, keys[i%len(keys)])
				results[i] = requestResult{allowed: allowed, latency: time.Since(started), err: err}
			}
		})
	}
	started := time.Now()
	close(start)
	group.Wait()
	return results, time.Since(started)
}

func reportLoad(config workload, results []requestResult, elapsed time.Duration) error {
	if elapsed >= config.window {
		return fmt.Errorf("load took %s, which spans a %s window", elapsed.Round(time.Millisecond), config.window)
	}
	allowed := make([]int64, config.clients)
	latencies := make([]time.Duration, len(results))
	for i, result := range results {
		if result.err != nil {
			return fmt.Errorf("rate limit request %d: %w", i+1, result.err)
		}
		if result.allowed {
			allowed[i%config.clients]++
		}
		latencies[i] = result.latency
	}
	var allowedTotal, expectedTotal int64
	for i, count := range allowed {
		requests := int64((len(results)-1-i)/config.clients + 1)
		expected := min(requests, config.limit)
		if count != expected {
			return fmt.Errorf("client %d: allowed %d requests, expected %d", i, count, expected)
		}
		allowedTotal += count
		expectedTotal += expected
	}

	slices.Sort(latencies)
	p50 := latencies[(len(latencies)*50+99)/100-1]
	p95 := latencies[(len(latencies)*95+99)/100-1]
	p99 := latencies[(len(latencies)*99+99)/100-1]
	fmt.Printf("Allowed: %d (expected %d) | Rejected: %d\n", allowedTotal, expectedTotal, int64(len(results))-allowedTotal)
	fmt.Printf("Elapsed: %s | Throughput: %.0f requests/s\n", elapsed.Round(time.Millisecond), float64(len(results))/elapsed.Seconds())
	fmt.Printf("Latency p50: %s | p95: %s | p99: %s\n", p50.Round(time.Microsecond), p95.Round(time.Microsecond), p99.Round(time.Microsecond))
	fmt.Println("Check: all requests completed, allowed counts match the per-client limit")
	fmt.Println()
	return nil
}

func demonstrateExpiry(ctx context.Context, limiter rateLimiter, key string, wantCount int64) error {
	count, err := limiter.redis.Get(ctx, key).Int64()
	if err != nil {
		return fmt.Errorf("read selected client counter: %w", err)
	}
	ttl, err := limiter.redis.PTTL(ctx, key).Result()
	if err != nil {
		return fmt.Errorf("read selected client TTL: %w", err)
	}
	if count != wantCount || ttl <= 0 || ttl > limiter.window {
		return fmt.Errorf("selected client: count %d (expected %d), TTL %s", count, wantCount, ttl)
	}
	fmt.Printf("=== 2/3 Counter while the window is active ===\n")
	fmt.Printf("Redis key: %s\n", key)
	fmt.Printf("GET: %d requests (expected %d)\n", count, wantCount)
	fmt.Printf("PTTL: %d ms remaining (window: %d ms)\n", ttl.Milliseconds(), limiter.window.Milliseconds())
	fmt.Printf("Client limit: %d requests | Requests rejected: %d\n\n", limiter.limit, max(count-limiter.limit, 0))

	timer := time.NewTimer(ttl + 50*time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	exists, err := limiter.redis.Exists(ctx, key).Result()
	if err != nil {
		return fmt.Errorf("check expired client key: %w", err)
	}
	if exists != 0 {
		return errors.New("client key survived the window")
	}
	count, allowed, err := limiter.request(ctx, key)
	if err != nil {
		return fmt.Errorf("make request after expiry: %w", err)
	}
	newTTL, err := limiter.redis.PTTL(ctx, key).Result()
	if err != nil {
		return fmt.Errorf("read renewed window TTL: %w", err)
	}
	if count != 1 || !allowed || newTTL <= 0 || newTTL > limiter.window {
		return fmt.Errorf("after expiry: count %d, allowed=%t, TTL %s", count, allowed, newTTL)
	}
	fmt.Printf("=== 3/3 Next window after expiration ===\n")
	fmt.Printf("Redis key: %s\n", key)
	fmt.Printf("EXISTS after expiry: %d\n", exists)
	fmt.Printf("First request in the new window: allowed=%t | count=%d\n", allowed, count)
	fmt.Printf("PTTL after recreating the key: %d ms\n", newTTL.Milliseconds())
	return nil
}
