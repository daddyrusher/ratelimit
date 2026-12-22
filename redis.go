package ratelimit

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed gcra.lua
var gcraSource string

var gcraScript = redis.NewScript(gcraSource)

// ErrUnavailable means that Redis was not asked: it has just failed several
// times in a row, or too many requests are already waiting for it.
var ErrUnavailable = errors.New("ratelimit: redis is unavailable")

// RedisOptions are the limits on waiting for Redis. Zero values mean defaults.
type RedisOptions struct {
	// Timeout for one request, 50ms by default.
	Timeout time.Duration
	// Pause is how long Redis is left alone after three failures in a row, 1s
	// by default. Then a single request tries again.
	Pause time.Duration
	// MaxInFlight is how many requests may wait for Redis at once, 1000 by
	// default. The rest get ErrUnavailable instead of queueing up.
	MaxInFlight int
}

const failuresBeforePause = 3

// Redis is a Store shared by all processes that use the same Redis, a single
// server or a cluster.
type Redis struct {
	client   redis.UniversalClient
	timeout  time.Duration
	pause    time.Duration
	inFlight chan struct{}

	start    time.Time
	failures atomic.Int32
	// retryAt is when Redis may be asked again, counted from start. Zero while
	// Redis is healthy.
	retryAt atomic.Int64
}

// NewRedis returns a store that uses client.
//
// The client must respect deadlines (ContextTimeoutEnabled: true), otherwise
// Timeout would have no effect. A client for a single server must not retry
// (MaxRetries: -1): when a reply is lost, a retry counts the same event twice.
func NewRedis(client redis.UniversalClient, options RedisOptions) (*Redis, error) {
	var respectsDeadlines bool
	switch c := client.(type) {
	case *redis.Client:
		respectsDeadlines = c.Options().ContextTimeoutEnabled
		if c.Options().MaxRetries > 0 {
			return nil, errors.New("ratelimit: the redis client must not retry, set MaxRetries to -1")
		}
	case *redis.ClusterClient:
		respectsDeadlines = c.Options().ContextTimeoutEnabled
	default:
		return nil, fmt.Errorf("ratelimit: unsupported redis client %T", client)
	}
	if !respectsDeadlines {
		return nil, errors.New("ratelimit: the redis client must have ContextTimeoutEnabled")
	}
	if options.Timeout < 0 || options.Pause < 0 || options.MaxInFlight < 0 {
		return nil, fmt.Errorf("ratelimit: negative redis options: %+v", options)
	}
	if options.Timeout == 0 {
		options.Timeout = 50 * time.Millisecond
	}
	if options.Pause == 0 {
		options.Pause = time.Second
	}
	if options.MaxInFlight == 0 {
		options.MaxInFlight = 1000
	}
	return &Redis{
		client:   client,
		timeout:  options.Timeout,
		pause:    options.Pause,
		inFlight: make(chan struct{}, options.MaxInFlight),
		start:    time.Now(),
	}, nil
}

// Take implements Store.
func (r *Redis) Take(ctx context.Context, key string, limit Limit, n int) (Decision, error) {
	if err := limit.Validate(); err != nil {
		return Decision{}, err
	}
	if n < 1 || n > limit.Burst {
		return Decision{}, ErrCost
	}
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	if !r.mayAsk() {
		return Decision{}, ErrUnavailable
	}
	select {
	case r.inFlight <- struct{}{}:
		defer func() { <-r.inFlight }()
	default:
		return Decision{}, ErrUnavailable
	}

	deadline, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	reply, err := gcraScript.Run(deadline, r.client, []string{key}, limit.interval(), limit.Burst, n).Int64Slice()
	if err != nil {
		// A caller that gave up says nothing about the health of Redis.
		if ctx.Err() == nil {
			r.failed(context.WithoutCancel(ctx))
		}
		return Decision{}, fmt.Errorf("ratelimit: redis: %w", err)
	}
	if r.failures.Load() != 0 { // no writes to shared memory while all is well
		r.failures.Store(0)
		r.retryAt.Store(0)
	}
	if len(reply) != 4 {
		return Decision{}, fmt.Errorf("ratelimit: redis: unexpected reply %v", reply)
	}
	return Decision{
		Allowed:    reply[0] == 1,
		Remaining:  int(reply[1]),
		RetryAfter: fromTicks(reply[2]),
		ResetAfter: fromTicks(reply[3]),
	}, nil
}

// mayAsk is false during a pause. When it ends, only one caller gets true and
// the pause is extended for the rest until that caller succeeds.
func (r *Redis) mayAsk() bool {
	retryAt := r.retryAt.Load()
	if retryAt == 0 {
		return true
	}
	now := int64(time.Since(r.start))
	return now >= retryAt && r.retryAt.CompareAndSwap(retryAt, now+int64(r.pause))
}

func (r *Redis) failed(ctx context.Context) {
	if r.failures.Add(1) < failuresBeforePause {
		return
	}
	r.retryAt.Store(int64(time.Since(r.start) + r.pause))
	if cluster, ok := r.client.(*redis.ClusterClient); ok {
		// Another node may have taken over. By itself the client would keep
		// asking the lost one for up to a minute.
		cluster.ReloadState(ctx)
	}
}
