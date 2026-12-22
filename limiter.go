package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"
)

// Policy is a named limit applied to every client separately.
type Policy struct {
	// Name separates the counters of policies that share a store and labels
	// their metrics.
	Name  string
	Limit Limit
	// Fallback says what to do while the store does not answer. Required,
	// except with Memory, which always answers.
	Fallback Fallback
	// Lease makes each process take that many events from the store at once
	// and hand them out itself. It is for clients so busy that asking the store
	// every time costs too much. In return the processes together may let
	// through up to Lease-1 events more each, and a client that has used up its
	// limit waits until a whole lease is available again. Keep Lease times the
	// number of processes well below the burst.
	Lease int
	// Observe lets every request through and only reports what would have been
	// refused. Use it to try a limit on real traffic.
	Observe bool
}

// Fallback is what a Limiter does while its store does not answer.
type Fallback struct {
	replicas int
	refuse   bool
}

// Refuse refuses every request, for operations where letting too many through
// is worse than an outage, such as password checks.
func Refuse() Fallback { return Fallback{refuse: true} }

// LocalShare lets each process enforce 1/replicas of the limit on its own.
// While there are no more processes than that, together they stay within the
// limit. The burst of a share is at least one event, so the total burst can
// reach the number of replicas.
func LocalShare(replicas int) Fallback { return Fallback{replicas: replicas} }

// Source tells what a decision is based on.
type Source string

// Sources of decisions.
const (
	SourceStore     Source = "store"      // the store answered
	SourceDenyCache Source = "deny_cache" // the store has already said how long to wait
	SourceLease     Source = "lease"      // taken from the store earlier
	SourceFallback  Source = "fallback"   // the store did not answer
)

// Event describes one decision to an observer.
type Event struct {
	Policy string
	// Allowed is the decision itself, even if Policy.Observe overruled it.
	Allowed  bool
	Source   Source
	Duration time.Duration
	// Err is why the store did not answer.
	Err error
}

// Option changes a Limiter.
type Option func(*Limiter)

// WithObserver calls observe after every decision, on the goroutine of the
// request.
func WithObserver(observe func(Event)) Option {
	return func(l *Limiter) { l.observe = observe }
}

// WithLocalKeys sets how many clients a process remembers for the deny cache,
// for leases and for LocalShare, separately. The default is 100,000.
func WithLocalKeys(n int) Option {
	return func(l *Limiter) { l.localKeys = n }
}

// Limiter applies one policy. It is safe for concurrent use.
type Limiter struct {
	policy    Policy
	store     Store
	observe   func(Event)
	localKeys int

	denied     *table[struct{}] // until when the store refuses a client, nil if unused
	leases     *leases          // nil if the policy has no lease
	local      *Memory
	localLimit Limit
}

// Names are part of store keys, metric labels and HTTP headers.
var policyName = regexp.MustCompile(`^[a-zA-Z0-9_.-]+$`)

// New returns a limiter that keeps its counters in store.
func New(store Store, policy Policy, options ...Option) (*Limiter, error) {
	if !policyName.MatchString(policy.Name) {
		return nil, fmt.Errorf("ratelimit: policy name %q must match %v", policy.Name, policyName)
	}
	if err := policy.Limit.Validate(); err != nil {
		return nil, fmt.Errorf("policy %q: %w", policy.Name, err)
	}
	if policy.Lease < 0 || policy.Lease > policy.Limit.Burst {
		return nil, fmt.Errorf("policy %q: lease %d is not between 0 and the burst", policy.Name, policy.Lease)
	}
	l := &Limiter{policy: policy, store: store, observe: func(Event) {}, localKeys: 100_000}
	for _, option := range options {
		option(l)
	}
	if _, ok := store.(*Memory); ok {
		return l, nil // asking it is as cheap as a cache
	}
	l.denied = newTable[struct{}](l.localKeys)

	if policy.Lease > 1 {
		l.leases = newLeases(policy.Lease, policy.Limit, l.localKeys)
	}

	switch fallback := policy.Fallback; {
	case fallback.refuse:
	case fallback.replicas > 0:
		l.local = NewMemory(l.localKeys)
		l.localLimit = Limit{
			Rate:   policy.Limit.Rate,
			Period: policy.Limit.Period * time.Duration(fallback.replicas),
			Burst:  max(1, policy.Limit.Burst/fallback.replicas),
		}
		if err := l.localLimit.Validate(); err != nil {
			return nil, fmt.Errorf("policy %q: local share: %w", policy.Name, err)
		}
	default:
		return nil, fmt.Errorf("policy %q: choose a fallback: Refuse or LocalShare", policy.Name)
	}
	return l, nil
}

// Policy returns the policy of the limiter.
func (l *Limiter) Policy() Policy { return l.policy }

// Allow decides whether client may do one more thing now.
func (l *Limiter) Allow(ctx context.Context, client string) Decision {
	return l.AllowN(ctx, client, 1)
}

// AllowN decides whether client may do n more things now: all of them or none.
// A cost that could never pass is refused.
func (l *Limiter) AllowN(ctx context.Context, client string, n int) Decision {
	start := time.Now()
	d, source, err := l.decide(ctx, client, n)
	l.observe(Event{
		Policy:   l.policy.Name,
		Allowed:  d.Allowed,
		Source:   source,
		Duration: time.Since(start),
		Err:      err,
	})
	if l.policy.Observe {
		d.Allowed, d.RetryAfter = true, 0
	}
	return d
}

func (l *Limiter) decide(ctx context.Context, client string, n int) (Decision, Source, error) {
	if n < 1 || n > l.policy.Limit.Burst {
		return Decision{}, SourceStore, ErrCost
	}
	key := l.policy.Name + ":" + client
	if d, ok := l.knownRefusal(key); ok {
		return d, SourceDenyCache, nil
	}
	if l.leases == nil {
		return l.ask(ctx, key, n, func() (Decision, error) { return l.store.Take(ctx, key, l.policy.Limit, n) })
	}
	own := l.leases.of(key)
	if err := own.lock(ctx); err != nil {
		return Decision{}, SourceLease, err
	}
	defer own.unlock()
	if d, ok := l.leases.spend(own, n); ok {
		return d, SourceLease, nil
	}
	if d, ok := l.leases.usedUp(own, n); ok {
		return d, SourceLease, nil
	}
	// The request before this one may just have been refused.
	if d, ok := l.knownRefusal(key); ok {
		return d, SourceDenyCache, nil
	}
	return l.ask(ctx, key, n, func() (Decision, error) { return l.leases.refill(ctx, l.store, key, own, n) })
}

// ask gets a decision from the store, remembers a refusal and falls back if
// there is no answer.
func (l *Limiter) ask(ctx context.Context, key string, n int, take func() (Decision, error)) (Decision, Source, error) {
	var asked int64
	if l.denied != nil {
		asked = l.denied.now()
	}
	d, err := take()
	switch {
	case err == nil:
		// If one event has to wait, so does any larger request, but not the
		// other way round. The wait is counted from before the question, so the
		// cache can only end it early.
		if !d.Allowed && n == 1 && l.denied != nil {
			l.denied.set(key, entry[struct{}]{until: asked + toTicks(d.RetryAfter)})
		}
		return d, SourceStore, nil
	case errors.Is(err, ErrCost), ctx.Err() != nil:
		return Decision{}, SourceStore, err
	default:
		return l.withoutStore(ctx, key, n), SourceFallback, err
	}
}

func (l *Limiter) knownRefusal(key string) (Decision, bool) {
	if l.denied == nil {
		return Decision{}, false
	}
	refusal, _ := l.denied.get(key)
	wait := refusal.until - l.denied.now()
	if wait <= 0 {
		return Decision{}, false
	}
	// The wait ends when this many events are available, the burst is reset when
	// all of them are.
	awaited := max(1, l.policy.Lease)
	return Decision{
		RetryAfter: fromTicks(wait),
		ResetAfter: fromTicks(wait + int64(l.policy.Limit.Burst-awaited)*l.policy.Limit.interval()),
	}, true
}

func (l *Limiter) withoutStore(ctx context.Context, key string, n int) Decision {
	const retry = time.Second
	if l.local == nil {
		return Decision{RetryAfter: retry}
	}
	d, err := l.local.Take(ctx, key, l.localLimit, n)
	if err != nil { // n does not fit into the share of this process
		return Decision{RetryAfter: retry}
	}
	return d
}
