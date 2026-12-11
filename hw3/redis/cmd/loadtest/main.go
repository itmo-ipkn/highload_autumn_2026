package main

import (
	"log"
	"net/http"
	"time"

	"redis-rate-limiter/internal/config"
	"redis-rate-limiter/internal/loadtest"
)

func main() {
	cfg, err := config.LoadTestConfig()
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	transport := &http.Transport{
		MaxIdleConns:        cfg.Concurrency * 2,
		MaxIdleConnsPerHost: cfg.Concurrency * 2,
		MaxConnsPerHost:     cfg.Concurrency * 2,
		IdleConnTimeout:     30 * time.Second,
	}
	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: transport,
	}
	defer client.CloseIdleConnections()

	loadtest.Run(cfg, client)

}
