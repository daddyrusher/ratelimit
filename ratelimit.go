// Package ratelimit limits how often something may happen, within one process
// or across many replicas that share a Redis.
package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Limit allows Rate events per Period on average and up to Burst at once.
// Over any stretch of time T at most Burst + Rate*T/Period events pass.
type Limit struct {
	Rate   int
	Period time.Duration
	Burst  int
}

// PerSecond allows rate events per second and up to burst at once.
func PerSecond(rate, burst int) Limit {
	return Limit{Rate: rate, Period: time.Second, Burst: burst}
}

// PerMinute allows rate events per minute and up to burst at once.
func PerMinute(rate, burst int) Limit {
	return Limit{Rate: rate, Period: time.Minute, Burst: burst}
}

const (
	maxPeriod = 366 * 24 * time.Hour
	maxRefill = 366 * 24 * time.Hour
)

// Validate reports why the limit cannot be enforced, or nil.
func (l Limit) Validate() error {
	switch {
	case l.Rate <= 0 || l.Period <= 0 || l.Burst <= 0:
		return fmt.Errorf("ratelimit: rate, period and burst must be positive: %+v", l)
	case l.Period > maxPeriod:
		return fmt.Errorf("ratelimit: period %v is longer than %v", l.Period, maxPeriod)
	case l.Period/time.Duration(l.Rate) < time.Microsecond:
		return fmt.Errorf("ratelimit: more than one event per microsecond: %+v", l)
	case int64(l.Burst) > toTicks(maxRefill)/l.interval():
		return fmt.Errorf("ratelimit: burst %d takes longer than %v to refill", l.Burst, maxRefill)
	}
	return nil
}

// Decision is the answer to one request.
type Decision struct {
	Allowed bool
	// Remaining is how many more events would pass right now.
	Remaining int
	// RetryAfter is how long to wait before the same request can pass. Zero if
	// it was allowed.
	RetryAfter time.Duration
	// ResetAfter is how long until the whole burst is available again.
	ResetAfter time.Duration
}

// ErrCost is returned for a request that could never pass: it costs less than
// one event or more than the whole burst.
var ErrCost = errors.New("ratelimit: cost must be between 1 and the burst")

// Store keeps the state of every key and decides atomically whether n more
// events fit into its limit. A refused request leaves the state unchanged.
type Store interface {
	Take(ctx context.Context, key string, limit Limit, n int) (Decision, error)
}
