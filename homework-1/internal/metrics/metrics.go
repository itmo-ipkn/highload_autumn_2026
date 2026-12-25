package metrics

import (
	"encoding/json"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Endpoint struct {
	Method string `json:"method"`
	Path   string `json:"path"`
}

type Router struct {
	mux       *http.ServeMux
	registry  *prometheus.Registry
	requests  *prometheus.CounterVec
	duration  *prometheus.HistogramVec
	endpoints []Endpoint
}

func NewRouter(mux *http.ServeMux, pod, datacenter string) *Router {
	registry := prometheus.NewRegistry()
	factory := promauto.With(prometheus.WrapRegistererWith(
		prometheus.Labels{"pod": pod, "datacenter": datacenter}, registry))

	return &Router{
		mux:      mux,
		registry: registry,
		requests: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total number of HTTP requests.",
		}, []string{"method", "path", "code"}),
		duration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "HTTP request duration in seconds.",
			Buckets: prometheus.ExponentialBuckets(0.00001, 2, 20),
		}, []string{"method", "path"}),
	}
}

func (r *Router) Handle(method, path string, next http.Handler) {
	labels := prometheus.Labels{"method": method, "path": path}
	r.duration.With(labels)

	handler := promhttp.InstrumentHandlerCounter(r.requests.MustCurryWith(labels), next)
	handler = promhttp.InstrumentHandlerDuration(r.duration.MustCurryWith(labels), handler)

	r.mux.Handle(method+" "+path, handler)
	r.endpoints = append(r.endpoints, Endpoint{Method: method, Path: path})
}

func (r *Router) MetricsHandler() http.Handler {
	return promhttp.HandlerFor(r.registry, promhttp.HandlerOpts{})
}

func (r *Router) EndpointsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(r.endpoints)
	})
}
