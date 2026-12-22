package httplimit

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"

	"github.com/daddyrusher/ratelimit"
)

func handler(t *testing.T, client Client, options ...Option) http.Handler {
	t.Helper()
	limiter, err := ratelimit.New(ratelimit.NewMemory(100), ratelimit.Policy{Name: "api", Limit: ratelimit.PerMinute(2, 2)})
	if err != nil {
		t.Fatal(err)
	}
	return New(limiter, client, options...)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
}

func get(t *testing.T, h http.Handler, remote string, header http.Header) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	r.RemoteAddr = remote
	if header != nil {
		r.Header = header
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestNewConnectionsDoNotGetANewLimit(t *testing.T) {
	h := handler(t, RemoteIP, WithHeaders())
	var last *httptest.ResponseRecorder
	for i, want := range []int{204, 204, 429} {
		last = get(t, h, "192.0.2.1:"+[]string{"1001", "1002", "1003"}[i], nil)
		if last.Code != want {
			t.Fatalf("request %d: got %d, want %d", i, last.Code, want)
		}
	}
	for name, want := range map[string]string{
		"Retry-After":      "30",
		"RateLimit-Policy": `"api";q=2;w=60`,
		"RateLimit":        `"api";r=0;t=60`,
	} {
		if got := last.Header().Get(name); got != want {
			t.Errorf("%s is %q, want %q", name, got, want)
		}
	}
	if got := get(t, h, "192.0.2.2:1001", nil).Code; got != 204 {
		t.Errorf("another client got %d", got)
	}
}

func TestWindowOfALargeDailyQuota(t *testing.T) {
	limiter, err := ratelimit.New(ratelimit.NewMemory(100), ratelimit.Policy{Name: "day",
		Limit: ratelimit.Limit{Rate: 200_000, Period: 24 * time.Hour, Burst: 200_000}})
	if err != nil {
		t.Fatal(err)
	}
	h := New(limiter, RemoteIP, WithHeaders())(http.NotFoundHandler())
	if got := get(t, h, "192.0.2.1:1", nil).Header().Get("RateLimit-Policy"); got != `"day";q=200000;w=86400` {
		t.Fatalf("got %s", got)
	}
}

func TestClients(t *testing.T) {
	forwarded := ForwardedFor(netip.MustParsePrefix("10.0.0.0/8"))
	chain := func(values ...string) http.Header { return http.Header{"X-Forwarded-For": values} }
	for name, test := range map[string]struct {
		client Client
		remote string
		header http.Header
		want   string
	}{
		"IPv4":                       {RemoteIP, "192.0.2.1:99", nil, "ip:192.0.2.1"},
		"IPv4 inside IPv6":           {RemoteIP, "[::ffff:192.0.2.1]:99", nil, "ip:192.0.2.1"},
		"IPv6 network":               {RemoteIP, "[2001:db8:1:2:3:4:5:6]:99", nil, "ip:2001:db8:1:2::/64"},
		"no header":                  {Header("X-Api-Key"), "192.0.2.1:99", nil, "ip:192.0.2.1"},
		"behind a proxy":             {forwarded, "10.0.0.1:99", chain("192.0.2.1"), "ip:192.0.2.1"},
		"behind two proxies":         {forwarded, "10.0.0.1:99", chain("192.0.2.1, 10.0.0.2"), "ip:192.0.2.1"},
		"made-up addresses in front": {forwarded, "10.0.0.1:99", chain("203.0.113.9", "192.0.2.1"), "ip:192.0.2.1"},
		"header from a stranger":     {forwarded, "192.0.2.1:99", chain("203.0.113.9"), "ip:192.0.2.1"},
		"garbage in the header":      {forwarded, "10.0.0.1:99", chain("192.0.2.1, nonsense"), "ip:10.0.0.1"},
		"address with a port":        {forwarded, "10.0.0.1:99", chain("192.0.2.1:4711"), "ip:192.0.2.1"},
		"IPv6 with a port":           {forwarded, "10.0.0.1:99", chain("[2001:db8::1]:4711"), "ip:2001:db8::/64"},
		"IPv6 in brackets":           {forwarded, "10.0.0.1:99", chain("[2001:db8::1]"), "ip:2001:db8::/64"},
		"proxy without the header":   {forwarded, "10.0.0.1:99", nil, "ip:10.0.0.1"},
	} {
		t.Run(name, func(t *testing.T) {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			r.RemoteAddr = test.remote
			r.Header = test.header
			if got := test.client(r); got != test.want {
				t.Errorf("got %q, want %q", got, test.want)
			}
		})
	}
}

func TestKeysDoNotRevealSecrets(t *testing.T) {
	h := handler(t, Header("X-Api-Key"))
	key := func(value string) http.Header { return http.Header{"X-Api-Key": {value}} }
	for _, want := range []int{204, 204, 429} {
		if got := get(t, h, "192.0.2.1:1", key("secret")).Code; got != want {
			t.Fatalf("got %d, want %d", got, want)
		}
	}
	if got := get(t, h, "192.0.2.1:1", key("other")).Code; got != 204 {
		t.Fatalf("another key got %d", got)
	}
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	r.Header = key("secret")
	if got := Header("X-Api-Key")(r); got != "id:2bb80d537b1da3e38bd30361aa855686" {
		t.Fatalf("got %q, want a hash", got)
	}
}
