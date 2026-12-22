// Package grpclimit limits calls to gRPC servers.
package grpclimit

import (
	"context"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/daddyrusher/ratelimit"
	"github.com/daddyrusher/ratelimit/internal/client"
)

// Client names the client a call is counted for.
type Client func(context.Context) string

// PeerIP counts by the address of the connection. IPv6 addresses are counted by
// their /64 network.
func PeerIP(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		return client.Peer(p.Addr.String())
	}
	return "unknown"
}

// Metadata counts by a metadata value, such as an API key, and by PeerIP if
// there is none. Check the value before limiting: with made-up values a client
// gets a new limit each time.
func Metadata(key string) Client {
	return func(ctx context.Context) string {
		if values := metadata.ValueFromIncomingContext(ctx, key); len(values) > 0 && values[0] != "" {
			return client.Secret(values[0])
		}
		return PeerIP(ctx)
	}
}

// Limits says which limiter applies to which call.
type Limits struct {
	// Methods are limiters by full method name. Use the generated constants,
	// such as pb.Quotes_Get_FullMethodName.
	Methods map[string]*ratelimit.Limiter
	// Default is for all other methods. If it is nil, they are not limited.
	Default *ratelimit.Limiter
}

// Unary limits unary calls. Calls over the limit fail with RESOURCE_EXHAUSTED
// and RetryInfo.
func Unary(limits Limits, client Client) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := limits.check(ctx, info.FullMethod, client); err != nil {
			return nil, err
		}
		return handler(ctx, request)
	}
}

// Stream limits how often streams are opened, not the messages in them.
func Stream(limits Limits, client Client) grpc.StreamServerInterceptor {
	return func(server any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := limits.check(stream.Context(), info.FullMethod, client); err != nil {
			return err
		}
		return handler(server, stream)
	}
}

func (l Limits) check(ctx context.Context, method string, client Client) error {
	limiter, ok := l.Methods[method]
	if !ok {
		limiter = l.Default
	}
	if limiter == nil {
		return nil
	}
	d := limiter.Allow(ctx, client(ctx))
	if d.Allowed {
		return nil
	}
	refusal := status.New(codes.ResourceExhausted, "rate limit exceeded")
	detailed, err := refusal.WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(d.RetryAfter)})
	if err != nil {
		return refusal.Err()
	}
	return detailed.Err()
}
