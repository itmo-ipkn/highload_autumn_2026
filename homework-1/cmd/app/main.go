package main

import (
	"log"
	"net/http"

	"homework-1/internal/items"
)

func main() {
	h := items.NewHandler(items.NewStore())

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /items", h.Create)
	mux.HandleFunc("GET /items/{id}", h.Get)
	mux.HandleFunc("PUT /items/{id}", h.Update)

	log.Fatal(http.ListenAndServe(":8080", mux))
}
