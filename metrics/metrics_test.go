package metrics

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/daddyrusher/ratelimit"
)

// socketTimeout is what a server that never replies causes.
func socketTimeout(t *testing.T) error {
	t.Helper()
	client, server := net.Pipe()
	defer func() { _, _ = client.Close(), server.Close() }()
	_ = client.SetReadDeadline(time.Now())
	_, err := client.Read(make([]byte, 1))
	return &net.OpError{Op: "read", Err: err}
}

func TestMetrics(t *testing.T) {
	registry := prometheus.NewPedanticRegistry()
	observe, err := New(registry)
	if err != nil {
		t.Fatal(err)
	}
	observe(ratelimit.Event{Policy: "api", Allowed: true, Source: ratelimit.SourceStore})
	observe(ratelimit.Event{Policy: "api", Source: ratelimit.SourceDenyCache})
	observe(ratelimit.Event{Policy: "api", Allowed: true, Source: ratelimit.SourceFallback, Err: ratelimit.ErrUnavailable})
	observe(ratelimit.Event{Policy: "api", Source: ratelimit.SourceFallback, Err: fmt.Errorf("redis: %w", context.DeadlineExceeded)})
	observe(ratelimit.Event{Policy: "api", Source: ratelimit.SourceFallback, Err: fmt.Errorf("redis: %w", socketTimeout(t))})
	observe(ratelimit.Event{Policy: "api", Source: ratelimit.SourceStore, Err: ratelimit.ErrCost})

	want := `
# HELP ratelimit_decisions_total Decisions by policy, result (allowed or refused) and source (store, deny_cache, lease or fallback).
# TYPE ratelimit_decisions_total counter
ratelimit_decisions_total{policy="api",result="allowed",source="fallback"} 1
ratelimit_decisions_total{policy="api",result="allowed",source="store"} 1
ratelimit_decisions_total{policy="api",result="refused",source="deny_cache"} 1
ratelimit_decisions_total{policy="api",result="refused",source="fallback"} 2
ratelimit_decisions_total{policy="api",result="refused",source="store"} 1
# HELP ratelimit_store_errors_total Decisions made without an answer of the store, by reason: not_asked (paused after failures or too many requests in flight), timeout, canceled (the caller gave up), cost (the request could never pass) or other.
# TYPE ratelimit_store_errors_total counter
ratelimit_store_errors_total{policy="api",reason="cost"} 1
ratelimit_store_errors_total{policy="api",reason="not_asked"} 1
ratelimit_store_errors_total{policy="api",reason="timeout"} 2
`
	if err := testutil.GatherAndCompare(registry, strings.NewReader(want), "ratelimit_decisions_total", "ratelimit_store_errors_total"); err != nil {
		t.Error(err)
	}
	if _, err := New(registry); err == nil {
		t.Error("registered twice")
	}
}
