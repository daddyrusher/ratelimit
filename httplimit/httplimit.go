// Package httplimit limits requests to HTTP handlers.
package httplimit

import (
	"fmt"
	"math"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/daddyrusher/ratelimit"
	"github.com/daddyrusher/ratelimit/internal/client"
)

// Client names the client a request is counted for.
type Client func(*http.Request) string

// RemoteIP counts by the address of the connection. Behind a proxy that is the
// proxy, see ForwardedFor. IPv6 addresses are counted by their /64 network.
func RemoteIP(r *http.Request) string { return client.Peer(r.RemoteAddr) }

// Header counts by the value of a header, such as an API key, and by RemoteIP
// if there is none. Check the value before limiting: with made-up values a
// client gets a new limit each time.
func Header(name string) Client {
	return func(r *http.Request) string {
		if value := r.Header.Get(name); value != "" {
			return client.Secret(value)
		}
		return RemoteIP(r)
	}
}

// ForwardedFor counts by the last address in X-Forwarded-For that is not one of
// the trusted proxies. Anything before it could be made up by the client. The
// header is ignored if the connection does not come from a trusted proxy.
func ForwardedFor(trusted ...netip.Prefix) Client {
	isTrusted := func(addr netip.Addr) bool {
		for _, network := range trusted {
			if network.Contains(addr) {
				return true
			}
		}
		return false
	}
	return func(r *http.Request) string {
		peer, err := netip.ParseAddrPort(r.RemoteAddr)
		if err != nil {
			return RemoteIP(r)
		}
		addr := peer.Addr().Unmap()
		hops := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
		for i := len(hops) - 1; i >= 0 && isTrusted(addr); i-- {
			hop, err := parseHop(strings.TrimSpace(hops[i]))
			if err != nil {
				break
			}
			addr = hop.Unmap()
		}
		return client.IP(addr)
	}
}

// parseHop also understands addresses with a port, which some proxies send.
func parseHop(s string) (netip.Addr, error) {
	if withPort, err := netip.ParseAddrPort(s); err == nil {
		return withPort.Addr(), nil
	}
	return netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(s, "["), "]"))
}

// Option changes the middleware.
type Option func(*middleware)

// WithHeaders adds the RateLimit and RateLimit-Policy headers to responses.
// They follow draft-ietf-httpapi-ratelimit-headers, which may still change.
func WithHeaders() Option { return func(m *middleware) { m.headers = true } }

type middleware struct {
	limiter *ratelimit.Limiter
	client  Client
	headers bool
	policy  string // the value of RateLimit-Policy
}

// New returns a middleware that answers 429 with Retry-After when a client is
// over the limit.
func New(limiter *ratelimit.Limiter, client Client, options ...Option) func(http.Handler) http.Handler {
	m := &middleware{limiter: limiter, client: client}
	for _, option := range options {
		option(m)
	}
	policy := limiter.Policy()
	// In floating point: the product can be too large for a Duration.
	window := math.Ceil(policy.Limit.Period.Seconds() * float64(policy.Limit.Burst) / float64(policy.Limit.Rate))
	m.policy = fmt.Sprintf("%q;q=%d;w=%d", policy.Name, policy.Limit.Burst, int64(window))

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			d := m.limiter.Allow(r.Context(), m.client(r))
			if m.headers {
				w.Header().Set("RateLimit-Policy", m.policy)
				w.Header().Set("RateLimit", fmt.Sprintf("%q;r=%d;t=%d", policy.Name, d.Remaining, seconds(d.ResetAfter)))
			}
			if !d.Allowed {
				w.Header().Set("Retry-After", strconv.FormatInt(max(1, seconds(d.RetryAfter)), 10))
				http.Error(w, http.StatusText(http.StatusTooManyRequests), http.StatusTooManyRequests)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// seconds rounds up, so that a client never comes back too early.
func seconds(d time.Duration) int64 { return int64((d + time.Second - 1) / time.Second) }
