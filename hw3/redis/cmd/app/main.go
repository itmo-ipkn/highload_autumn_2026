package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"redis-rate-limiter/internal/app"
	"redis-rate-limiter/internal/config"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("application error: %v", err)
	}
}

func run() error {
	cfg, err := config.LoadAppConfig()
	if err != nil {
		return fmt.Errorf("failed to load config: %w", err)
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.RedisAddr,
		PoolSize:     128,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  1 * time.Second,
		WriteTimeout: 1 * time.Second,
	})
	defer func() {
		if closeErr := rdb.Close(); closeErr != nil {
			log.Printf("failed to close redis client: %v", closeErr)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	app := app.NewApplication(cfg, rdb)

	errCh := make(chan error, 1)
	go func() {
		log.Printf("HTTP listening on :%s limit=%d window=%d", cfg.AppPort, cfg.RateLimit, cfg.RateWindow)
		errCh <- app.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		log.Println("shutdown signal received, stopping HTTP server...")
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelShutdown()
		if err := app.Shutdown(shutdownCtx); err != nil {
			log.Printf("graceful shutdown failed: %v", err)
			if closeErr := app.Close(); closeErr != nil {
				log.Printf("force close failed: %v", closeErr)
			}
		}

		serveErr := <-errCh
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			return fmt.Errorf("HTTP server failed: %w", serveErr)
		}
	case serveErr := <-errCh:
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			_ = app.Close()
			return fmt.Errorf("HTTP server failed: %w", serveErr)
		}
	}

	return nil
}
