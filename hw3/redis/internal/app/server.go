package app

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"redis-rate-limiter/internal/config"
	"redis-rate-limiter/internal/ratelimiter"
)

type Application struct {
	server  *http.Server
	limiter *ratelimiter.RateLimiter
	config  config.AppConfig
}

func NewApplication(cfg config.AppConfig, rdb *redis.Client) *Application {
	a := &Application{
		limiter: ratelimiter.NewRateLimiter(rdb, cfg.RateLimit, cfg.RateWindow),
		config:  cfg,
	}

	a.server = &http.Server{
		Addr:              ":" + cfg.AppPort,
		Handler:           a.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	return a
}

func (a *Application) ListenAndServe() error {
	return a.server.ListenAndServe()
}

func (a *Application) routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		host, err := getClientHost(r)
		if err != nil {
			http.Error(w, "invalid client identity", http.StatusBadRequest)
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
		defer cancel()

		result, err := a.limiter.Allow(ctx, host)
		if err != nil {
			http.Error(w, "rate limiter unavailable", http.StatusServiceUnavailable)
			return
		}

		w.Header().Set("X-RateLimit-Limit", strconv.FormatInt(a.limiter.GetLimit(), 10))
		w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(max(0, a.limiter.GetLimit()-result.Count), 10))
		w.Header().Set("X-RateLimit-Reset-After", strconv.FormatInt(max(1, int64(result.Ttl/time.Second)), 10))

		if !result.Allowed {
			w.Header().Set("Retry-After", strconv.FormatInt(int64(result.Ttl.Seconds()), 10))
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})
	return mux
}

func (a *Application) Shutdown(ctx context.Context) error {
	return a.server.Shutdown(ctx)
}

func (a *Application) Close() error {
	return a.server.Close()
}

func getClientHost(r *http.Request) (string, error) {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return "", fmt.Errorf("invalid remote address: %w", err)
	}

	return host, nil
}
