package grpclimit

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	health_pb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/daddyrusher/ratelimit"
)

func once(t *testing.T, name string) *ratelimit.Limiter {
	t.Helper()
	l, err := ratelimit.New(ratelimit.NewMemory(100), ratelimit.Policy{Name: name, Limit: ratelimit.PerMinute(1, 1)})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func serve(t *testing.T, limits Limits, client Client) string {
	t.Helper()
	l, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer(grpc.UnaryInterceptor(Unary(limits, client)), grpc.StreamInterceptor(Stream(limits, client)))
	health_pb.RegisterHealthServer(s, health.NewServer())
	go func() { _ = s.Serve(l) }()
	t.Cleanup(s.Stop)
	return l.Addr().String()
}

func dial(t *testing.T, addr string) health_pb.HealthClient {
	t.Helper()
	c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return health_pb.NewHealthClient(c)
}

func wantRefusal(t *testing.T, err error) {
	t.Helper()
	s := status.Convert(err)
	if s.Code() != codes.ResourceExhausted || len(s.Details()) != 1 {
		t.Fatalf("got %v with details %v, want ResourceExhausted with RetryInfo", err, s.Details())
	}
	info, ok := s.Details()[0].(*errdetails.RetryInfo)
	if delay := info.GetRetryDelay().AsDuration(); !ok || delay <= 55*time.Second || delay > time.Minute {
		t.Fatalf("got %v, want to retry in about a minute", s.Details())
	}
}

func check(ctx context.Context, c health_pb.HealthClient) error {
	_, err := c.Check(ctx, &health_pb.HealthCheckRequest{})
	return err
}

func watch(ctx context.Context, c health_pb.HealthClient) error {
	stream, err := c.Watch(ctx, &health_pb.HealthCheckRequest{})
	if err == nil {
		_, err = stream.Recv()
	}
	return err
}

func TestNewConnectionsDoNotGetANewLimit(t *testing.T) {
	addr := serve(t, Limits{Default: once(t, "all")}, PeerIP)
	if err := check(t.Context(), dial(t, addr)); err != nil {
		t.Fatal(err)
	}
	wantRefusal(t, check(t.Context(), dial(t, addr)))
	wantRefusal(t, watch(t.Context(), dial(t, addr))) // Default is one limiter for all methods
}

func TestMethodsHaveTheirOwnLimits(t *testing.T) {
	c := dial(t, serve(t, Limits{Methods: map[string]*ratelimit.Limiter{
		health_pb.Health_Watch_FullMethodName: once(t, "watch"),
	}}, PeerIP))
	if err := watch(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	wantRefusal(t, watch(t.Context(), c))
	for range 5 {
		if err := check(t.Context(), c); err != nil {
			t.Fatalf("a method without a limit: %v", err)
		}
	}
}

func TestMetadataSeparatesClients(t *testing.T) {
	c := dial(t, serve(t, Limits{Default: once(t, "all")}, Metadata("x-api-key")))
	as := func(key string) context.Context {
		return metadata.AppendToOutgoingContext(t.Context(), "x-api-key", key)
	}
	if err := check(as("a"), c); err != nil {
		t.Fatal(err)
	}
	wantRefusal(t, check(as("a"), c))
	if err := check(as("b"), c); err != nil {
		t.Fatal(err)
	}
}
