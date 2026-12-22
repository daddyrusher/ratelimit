package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/daddyrusher/ratelimit/cmd/demo/quotes"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

// TestDemoWorksWithoutRedis starts the service with nothing behind REDIS_URL.
func TestDemoWorksWithoutRedis(t *testing.T) {
	defer goleak.VerifyNone(t)
	env := map[string]string{
		"HTTP_ADDR": freeAddr(t), "GRPC_ADDR": freeAddr(t), "ADMIN_ADDR": freeAddr(t),
		"REDIS_URL": "redis://" + freeAddr(t), "RATE": "4", "LEASE": "2", "MAX_REPLICAS": "2",
	}
	c, err := loadConfig(func(name string) string { return env[name] })
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- run(ctx, c) }()

	httpClient := &http.Client{Transport: &http.Transport{}}
	defer httpClient.CloseIdleConnections()
	do := func(method, addr, path string) (int, string) {
		request, err := http.NewRequestWithContext(t.Context(), method, "http://"+addr+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := httpClient.Do(request)
		if err != nil {
			return 0, err.Error()
		}
		defer func() { _ = response.Body.Close() }()
		body, _ := io.ReadAll(response.Body)
		return response.StatusCode, string(body)
	}
	for start := time.Now(); ; time.Sleep(10 * time.Millisecond) {
		select {
		case err := <-stopped:
			t.Fatal("stopped at once: ", err)
		default:
		}
		if code, body := do("GET", c.adminAddr, "/healthz"); code == 200 {
			break
		} else if time.Since(start) > 5*time.Second {
			t.Fatal("not ready: ", body)
		}
	}

	// The share of one replica is 2 per second and 2 at once.
	for i, want := range []int{200, 200, 429} {
		if code, _ := do("GET", c.httpAddr, "/exact"); code != want {
			t.Errorf("/exact, request %d: got %d, want %d", i, code, want)
		}
	}
	for range 10 {
		if code, _ := do("GET", c.httpAddr, "/observed"); code != 200 {
			t.Errorf("/observed: got %d", code)
		}
	}
	if code, _ := do("POST", c.httpAddr, "/login"); code != 429 {
		t.Errorf("/login without Redis: got %d, want 429", code)
	}

	connection, err := grpc.NewClient(c.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []codes.Code{codes.OK, codes.OK, codes.ResourceExhausted} {
		_, err := quotes.NewQuotesClient(connection).Get(t.Context(), &quotes.GetRequest{})
		if status.Code(err) != want {
			t.Errorf("gRPC call %d: got %v, want %v", i, err, want)
		}
	}
	_ = connection.Close()

	if _, body := do("GET", c.adminAddr, "/metrics"); !strings.Contains(body, `ratelimit_decisions_total{policy="login",result="refused",source="fallback"} 1`) {
		t.Error("the refused login is not in the metrics")
	}

	cancel()
	select {
	case err := <-stopped:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Error("did not stop")
	}
}

func TestConfigErrorsDoNotRevealThePassword(t *testing.T) {
	env := map[string]string{"REDIS_URL": "redis://:hunter2@host:port:1", "RATE": "0"}
	_, err := loadConfig(func(name string) string { return env[name] })
	if err == nil || strings.Contains(err.Error(), "hunter2") || !strings.Contains(err.Error(), "RATE") {
		t.Fatalf("got %v", err)
	}
}
