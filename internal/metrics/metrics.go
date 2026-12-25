// Package metrics exposes the storage layer's Prometheus metrics.
//
// Labels take values from small fixed sets: routes, not paths, and never a
// key, so no record can be identified and the number of series stays bounded.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Set is one process's metrics.
type Set struct {
	registry *prometheus.Registry
	http     *prometheus.HistogramVec
	errors   prometheus.Counter
}

// New returns a set with the Go runtime, process and HTTP metrics, plus extra.
func New(extra ...prometheus.Collector) *Set {
	s := &Set{
		registry: prometheus.NewRegistry(),
		http: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "emergency_http_request_duration_seconds",
			Help:    "Time to answer an HTTP request.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		}, []string{"method", "route", "status"}),
		// Without labels, so that it exists, at 0, before the first error.
		// Prometheus sees no increase in a series that starts at 1.
		errors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "emergency_http_server_errors_total",
			Help: "HTTP requests answered with a 5xx status.",
		}),
	}
	s.registry.MustRegister(collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), s.http, s.errors)
	s.registry.MustRegister(extra...)
	return s
}

// Handler serves the metrics as text, for GET /metrics.
func (s *Set) Handler() http.HandlerFunc {
	return promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{}).ServeHTTP
}

var methods = map[string]bool{
	http.MethodGet: true, http.MethodHead: true, http.MethodPost: true, http.MethodPut: true,
	http.MethodPatch: true, http.MethodDelete: true, http.MethodOptions: true,
}

// ObserveHTTP records one answered request. route is the pattern that matched,
// or "" if none did. A client may send any word as the method, so unknown ones
// share a label.
func (s *Set) ObserveHTTP(method, route string, status int, took time.Duration) {
	if !methods[method] {
		method = "other"
	}
	if route == "" {
		route = "none"
	}
	s.http.WithLabelValues(method, route, strconv.Itoa(status)).Observe(took.Seconds())
	if status >= 500 {
		s.errors.Inc()
	}
}
