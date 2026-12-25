package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type client struct {
	name string
	rps  int
}

type result struct {
	allowed   map[int64]int
	rejected  map[int64]int
	latencies []time.Duration
	errors    int
}

func main() {
	addr := flag.String("addr", "redis:6379", "redis address")
	limit := flag.Int64("limit", 100, "requests per window")
	window := flag.Duration("window", 10*time.Second, "window size")
	windows := flag.Int("windows", 3, "number of windows to run")
	flag.Parse()

	clients := []client{
		{"normal-1", 5}, {"normal-2", 5}, {"normal-3", 8},
		{"heavy-1", 100}, {"heavy-2", 200}, {"heavy-3", 500},
	}

	rdb := redis.NewClient(&redis.Options{Addr: *addr})
	defer rdb.Close()
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatal(err)
	}
	l := &limiter{client: rdb, limit: *limit, window: *window}

	start := time.Now().Truncate(*window).Add(*window)
	end := start.Add(time.Duration(*windows) * *window)
	fmt.Printf("limit %d requests per %s, running %s\n", *limit, *window, end.Sub(start))
	time.Sleep(time.Until(start))

	results := make([]result, len(clients))
	var wg sync.WaitGroup
	for i, c := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = run(ctx, l, c, start, end)
		}()
	}
	wg.Wait()

	report(clients, results, start, end, *window)
}

func run(ctx context.Context, l *limiter, c client, start, end time.Time) result {
	r := result{allowed: make(map[int64]int), rejected: make(map[int64]int)}
	interval := time.Second / time.Duration(c.rps)
	for next := start; next.Before(end); next = next.Add(interval) {
		time.Sleep(time.Until(next))

		began := time.Now()
		ok, err := l.allow(ctx, c.name, next)
		r.latencies = append(r.latencies, time.Since(began))

		w := next.Unix() / int64(l.window.Seconds())
		switch {
		case err != nil:
			r.errors++
		case ok:
			r.allowed[w]++
		default:
			r.rejected[w]++
		}
	}
	return r
}

func report(clients []client, results []result, start, end time.Time, window time.Duration) {
	var latencies []time.Duration
	errors := 0

	fmt.Printf("\n%-10s %-10s %8s %8s %8s\n", "window", "client", "sent", "allowed", "rejected")
	for t := start; t.Before(end); t = t.Add(window) {
		w := t.Unix() / int64(window.Seconds())
		for i, c := range clients {
			allowed, rejected := results[i].allowed[w], results[i].rejected[w]
			fmt.Printf("%-10s %-10s %8d %8d %8d\n", t.UTC().Format("15:04:05"), c.name, allowed+rejected, allowed, rejected)
		}
	}
	for _, r := range results {
		latencies = append(latencies, r.latencies...)
		errors += r.errors
	}
	slices.Sort(latencies)
	percentile := func(p float64) time.Duration {
		return latencies[int(float64(len(latencies)-1)*p)].Round(time.Microsecond)
	}
	fmt.Printf("\nrequests %d, errors %d, %.0f rps, latency p50 %s p99 %s\n",
		len(latencies), errors, float64(len(latencies))/end.Sub(start).Seconds(), percentile(0.5), percentile(0.99))
}
