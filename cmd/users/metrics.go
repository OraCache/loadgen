package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"time"
)

var labels = []string{"mode", "layer", "op"}
var duration = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "social_duration_seconds", Help: "Request or backend call duration including failures.", Buckets: prometheus.ExponentialBuckets(0.00005, 1.6, 25)}, labels)
var failures = promauto.NewCounterVec(prometheus.CounterOpts{Name: "social_errors_total", Help: "Failed requests and backend calls."}, labels)
var outcomes = promauto.NewCounterVec(prometheus.CounterOpts{Name: "social_cache_total", Help: "OraCache lookup results."}, []string{"result"})

func init() {
	for _, mode := range []string{"direct", "cache"} {
		for _, layer := range []string{"http", "postgres", "oracache"} {
			for _, op := range []string{"read", "write"} {
				duration.WithLabelValues(mode, layer, op)
				failures.WithLabelValues(mode, layer, op)
			}
		}
	}
	for _, r := range []string{"hit", "miss", "error"} {
		outcomes.WithLabelValues(r)
	}
}
func (s *service) observe(layer, op string, start time.Time, failed bool) {
	mode := "direct"
	if s.cacheEnabled {
		mode = "cache"
	}
	duration.WithLabelValues(mode, layer, op).Observe(time.Since(start).Seconds())
	if failed {
		failures.WithLabelValues(mode, layer, op).Inc()
	}
}
