package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	"github.com/daddyrusher/ratelimit"
	"github.com/daddyrusher/ratelimit/cmd/demo/quotes"
	"github.com/daddyrusher/ratelimit/grpclimit"
	"github.com/daddyrusher/ratelimit/httplimit"
	"github.com/daddyrusher/ratelimit/metrics"
)

const (
	quote        = "Simplicity is prerequisite for reliability."
	clientHeader = "X-Api-Key"
	// shutdownTimeout is less than the 30s Kubernetes waits before killing a pod.
	shutdownTimeout = 20 * time.Second
)

type quotesServer struct {
	quotes.UnimplementedQuotesServer
}

func (quotesServer) Get(context.Context, *quotes.GetRequest) (*quotes.GetResponse, error) {
	return &quotes.GetResponse{Text: quote}, nil
}

// run serves until ctx is done and then lets running requests finish.
func run(ctx context.Context, c config) error {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	observe, err := metrics.New(registry)
	if err != nil {
		return err
	}
	client := redis.NewClient(c.redis)
	defer func() { _ = client.Close() }()
	store, err := ratelimit.NewRedis(client, ratelimit.RedisOptions{})
	if err != nil {
		return err
	}

	limit := ratelimit.PerSecond(c.rate, c.burst)
	var errs []error
	limiter := func(policy ratelimit.Policy) *ratelimit.Limiter {
		l, err := ratelimit.New(store, policy, ratelimit.WithObserver(observe))
		errs = append(errs, err)
		return l
	}
	exact := limiter(ratelimit.Policy{Name: "exact", Limit: limit, Fallback: ratelimit.LocalShare(c.replicas)})
	leased := limiter(ratelimit.Policy{Name: "leased", Limit: limit, Lease: c.lease, Fallback: ratelimit.LocalShare(c.replicas)})
	observed := limiter(ratelimit.Policy{Name: "observed", Limit: limit, Observe: true, Fallback: ratelimit.LocalShare(c.replicas)})
	login := limiter(ratelimit.Policy{Name: "login", Limit: ratelimit.PerMinute(5, 5), Fallback: ratelimit.Refuse()})
	rpc := limiter(ratelimit.Policy{Name: "grpc", Limit: limit, Fallback: ratelimit.LocalShare(c.replicas)})
	if err := errors.Join(errs...); err != nil {
		return err
	}

	answer := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, quote+"\n") })
	// The demo has no accounts, a real service checks the key first.
	limited := func(l *ratelimit.Limiter) http.Handler {
		return httplimit.New(l, httplimit.Header(clientHeader), httplimit.WithHeaders())(answer)
	}
	public := http.NewServeMux()
	public.Handle("GET /exact", limited(exact))
	public.Handle("GET /leased", limited(leased))
	public.Handle("GET /observed", limited(observed))
	public.Handle("POST /login", httplimit.New(login, httplimit.RemoteIP)(answer))
	public.Handle("GET /unlimited", answer)

	admin := http.NewServeMux()
	admin.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	// Losing Redis must not take the pods out of service: limits have a fallback.
	admin.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})

	limits := grpclimit.Limits{Default: rpc}
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(grpclimit.Unary(limits, grpclimit.Metadata(clientHeader))),
		grpc.StreamInterceptor(grpclimit.Stream(limits, grpclimit.Metadata(clientHeader))), //nolint:contextcheck // the context comes with each stream
	)
	quotes.RegisterQuotesServer(grpcServer, quotesServer{})

	return serve(ctx, c, public, admin, grpcServer)
}

func serve(ctx context.Context, c config, public, admin http.Handler, grpcServer *grpc.Server) error {
	var listeners []net.Listener
	for _, addr := range []string{c.httpAddr, c.adminAddr, c.grpcAddr} {
		l, err := new(net.ListenConfig).Listen(ctx, "tcp", addr)
		if err != nil {
			for _, open := range listeners {
				_ = open.Close()
			}
			return err
		}
		listeners = append(listeners, l)
	}
	server := func(h http.Handler) *http.Server {
		return &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
			WriteTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
	}
	publicServer, adminServer := server(public), server(admin)

	stopped := make(chan error, 3)
	go func() { stopped <- publicServer.Serve(listeners[0]) }()
	go func() { stopped <- adminServer.Serve(listeners[1]) }()
	go func() { stopped <- grpcServer.Serve(listeners[2]) }()
	slog.Info("demo is ready", "http", c.httpAddr, "grpc", c.grpcAddr, "admin", c.adminAddr)

	var failure error
	select {
	case <-ctx.Done():
	case err := <-stopped:
		failure = fmt.Errorf("a server stopped: %w", err)
	}
	slog.Info("stopping")
	deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	stopHard := context.AfterFunc(deadline, grpcServer.Stop)
	defer stopHard()
	err := publicServer.Shutdown(deadline)
	grpcServer.GracefulStop()
	return errors.Join(failure, err, adminServer.Shutdown(deadline))
}
