// Package metrics counts decisions for Prometheus. Clients never become labels:
// their number is unbounded.
package metrics

import (
	"context"
	"errors"
	"net"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/daddyrusher/ratelimit"
)

// New registers the metrics and returns an observer for ratelimit.WithObserver.
// Share one observer between all limiters of a process.
func New(registry prometheus.Registerer) (func(ratelimit.Event), error) {
	decisions := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ratelimit_decisions_total",
		Help: "Decisions by policy, result (allowed or refused) and source (store, deny_cache, lease or fallback).",
	}, []string{"policy", "result", "source"})
	storeErrors := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ratelimit_store_errors_total",
		Help: "Decisions made without an answer of the store, by reason: not_asked (paused after failures or too many requests in flight), timeout, canceled (the caller gave up), cost (the request could never pass) or other.",
	}, []string{"policy", "reason"})
	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ratelimit_decision_duration_seconds",
		Help:    "How long a request waited for the decision, by its source.",
		Buckets: []float64{.000001, .00001, .0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1},
	}, []string{"source"})
	for _, c := range []prometheus.Collector{decisions, storeErrors, duration} {
		if err := registry.Register(c); err != nil {
			return nil, err
		}
	}
	return func(e ratelimit.Event) {
		result := "refused"
		if e.Allowed {
			result = "allowed"
		}
		decisions.WithLabelValues(e.Policy, result, string(e.Source)).Inc()
		duration.WithLabelValues(string(e.Source)).Observe(e.Duration.Seconds())
		if e.Err != nil {
			storeErrors.WithLabelValues(e.Policy, reason(e.Err)).Inc()
		}
	}, nil
}

func reason(err error) string {
	var network net.Error
	switch {
	case errors.Is(err, ratelimit.ErrCost):
		return "cost"
	case errors.Is(err, ratelimit.ErrUnavailable):
		return "not_asked"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &network) && network.Timeout():
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "other"
	}
}
