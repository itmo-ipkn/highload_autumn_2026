package main

import (
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"

	"homework-1/internal/items"
	"homework-1/internal/metrics"
)

func main() {
	pod := mustEnv("POD_ID")
	datacenter := mustEnv("DATACENTER")
	failureRate, err := strconv.ParseFloat(mustEnv("FAILURE_RATE"), 64)
	if err != nil {
		log.Fatalf("FAILURE_RATE: %v", err)
	}

	h := items.NewHandler(items.NewStore())

	mux := http.NewServeMux()
	router := metrics.NewRouter(mux, pod, datacenter)
	router.Handle("POST", "/items", withFailures(failureRate, h.Create))
	router.Handle("GET", "/items/{id}", withFailures(failureRate, h.Get))
	router.Handle("PUT", "/items/{id}", withFailures(failureRate, h.Update))

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("GET /metrics", router.MetricsHandler())
	mux.Handle("GET /handlers", router.EndpointsHandler())

	log.Fatal(http.ListenAndServe(":8080", mux))
}

func withFailures(rate float64, next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rand.Float64() < rate {
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		next(w, r)
	})
}

func mustEnv(name string) string {
	value := os.Getenv(name)
	if value == "" {
		log.Fatalf("%s is not set", name)
	}
	return value
}
