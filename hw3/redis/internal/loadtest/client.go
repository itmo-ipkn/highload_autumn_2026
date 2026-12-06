package loadtest

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"redis-rate-limiter/internal/config"
)

type Stats struct {
	Allowed atomic.Int64
	Limited atomic.Int64
	Failed  atomic.Int64
}

func Run(cfg config.TestConfig, client *http.Client) {
	stats := Stats{}
	wg := sync.WaitGroup{}

	jobs := make(chan struct{}, cfg.Concurrency)
	start := time.Now()

	for worker := 0; worker < cfg.Concurrency; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				sendRequest(cfg.AppUrl, client, &stats)
			}
		}()
	}

	for i := 0; i < cfg.TotalRequests; i++ {
		jobs <- struct{}{}
	}

	close(jobs)
	wg.Wait()

	elapsed := time.Since(start)
	allowed := stats.Allowed.Load()
	limited := stats.Limited.Load()
	failed := stats.Failed.Load()
	processed := allowed + limited + failed

	rps := .0
	if elapsed > 0 {
		rps = float64(processed) / elapsed.Seconds()
	}

	fmt.Println()
	fmt.Println("========== REDIS RATE LIMITER LOAD TEST ==========")
	fmt.Printf("Target:         %s\n", cfg.AppUrl)
	fmt.Printf("Total Requests: %d\n", cfg.TotalRequests)
	fmt.Printf("Processed:      %d\n", processed)
	fmt.Printf("Concurrency:    %d\n", cfg.Concurrency)
	fmt.Printf("Duration:       %s\n", elapsed.Round(time.Millisecond))
	fmt.Printf("Throughput:     %.2f req/s\n", rps)
	fmt.Println("--------------------------------------------------")
	fmt.Printf("HTTP 200:       %d\n", allowed)
	fmt.Printf("HTTP 429:       %d\n", limited)
	fmt.Printf("Errors:         %d\n", failed)
	fmt.Println("==================================================")

	if processed != int64(cfg.TotalRequests) {
		fmt.Fprintln(os.Stderr, "ERROR: request accounting mismatch")
		os.Exit(1)
	}

	if failed > 0 {
		fmt.Fprintf(os.Stderr, "ERROR: %d requests failed\n", failed)
		os.Exit(1)
	}

	if cfg.MaxAllowed > 0 && allowed > cfg.MaxAllowed {
		fmt.Fprintf(os.Stderr, "ERROR: rate limit exceeded (allowed=%d, max=%d)\n", allowed, cfg.MaxAllowed)
		os.Exit(1)
	}
}

func sendRequest(url string, client *http.Client, stats *Stats) {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		stats.Failed.Add(1)
		return
	}

	resp, err := client.Do(req)
	if err != nil {
		stats.Failed.Add(1)
		return
	}
	defer resp.Body.Close()

	_, _ = io.Copy(io.Discard, resp.Body)

	switch resp.StatusCode {
	case http.StatusOK:
		stats.Allowed.Add(1)
	case http.StatusTooManyRequests:
		if err := validateRateLimitHeaders(resp); err != nil {
			stats.Failed.Add(1)
			return
		}
		stats.Limited.Add(1)
	default:
		stats.Failed.Add(1)
	}
}

func validateRateLimitHeaders(resp *http.Response) error {
	requiredHeaders := []string{
		"X-RateLimit-Limit",
		"X-RateLimit-Remaining",
		"X-RateLimit-Reset-After",
		"Retry-After",
	}

	for _, header := range requiredHeaders {
		if resp.Header.Get(header) == "" {
			return fmt.Errorf("missing response header: %s", header)
		}
	}

	return nil
}
