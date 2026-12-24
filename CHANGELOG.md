# Changelog

Until v1.0.0 minor versions may change the API.

## v0.1.0 (2026-12-24)

- Exact limits (GCRA) in process memory, Redis and Redis Cluster.
- Decisions without Redis: a local share of the limit, or a refusal.
- Optional leases for very busy clients, observation without refusals.
- Middleware for `net/http`, interceptors for gRPC, Prometheus metrics.
