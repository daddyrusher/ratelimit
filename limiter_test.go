package ratelimit

import (
	"context"
	"errors"
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"
)

// remote stands for a store in another process.
type remote struct {
	memory *Memory
	err    error
	asked  int
}

func (r *remote) Take(ctx context.Context, key string, limit Limit, n int) (Decision, error) {
	r.asked++
	if r.err != nil {
		return Decision{}, r.err
	}
	return r.memory.Take(ctx, key, limit, n)
}

func newLimiter(t *testing.T, store Store, policy Policy, options ...Option) *Limiter {
	t.Helper()
	l, err := New(store, policy, options...)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestDenyCacheChangesNoDecision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limit := PerSecond(10, 5)
		store := &remote{memory: NewMemory(1000)}
		cached := newLimiter(t, store, Policy{Name: "p", Limit: limit, Fallback: Refuse()})
		plain := NewMemory(1000)
		random := rand.New(rand.NewPCG(3, 4))

		const requests = 5000
		for i := range requests {
			n := 1
			if random.IntN(10) == 0 {
				n = 1 + random.IntN(5)
			}
			got, want := cached.AllowN(t.Context(), "a", n), take(t, plain, "a", limit, n)
			// For n > 1 a cached refusal only knows when one event may pass.
			if n > 1 {
				got.RetryAfter, want.RetryAfter = 0, 0
			}
			if got != want {
				t.Fatalf("request %d for %d: got %+v, without the cache %+v", i, n, got, want)
			}
			time.Sleep(time.Duration(random.IntN(20)) * time.Millisecond)
		}
		if store.asked > requests/2 {
			t.Errorf("the store was asked %d times for %d requests", store.asked, requests)
		}
	})
}

func TestLocalSharesTogetherStayWithinTheLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const replicas = 4
		limit := PerSecond(100, 40)
		var limiters []*Limiter
		for range replicas {
			limiters = append(limiters, newLimiter(t, &remote{err: errors.New("down")},
				Policy{Name: "p", Limit: limit, Fallback: LocalShare(replicas)}))
		}
		allowed := 0
		for range 1000 { // ten seconds
			for _, l := range limiters {
				for range 3 {
					if l.Allow(t.Context(), "a").Allowed {
						allowed++
					}
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		if most := 40 + 1000; allowed > most || allowed < most*98/100 {
			t.Fatalf("%d passed, want about %d and no more", allowed, most)
		}
	})
}

func TestRefuseLetsNothingThroughWithoutTheStore(t *testing.T) {
	store := &remote{err: errors.New("down")}
	l := newLimiter(t, store, Policy{Name: "login", Limit: PerMinute(5, 5), Fallback: Refuse()})
	if d := l.Allow(t.Context(), "a"); d.Allowed || d.RetryAfter == 0 {
		t.Fatalf("got %+v, want a refusal with a time to retry", d)
	}
}

func TestObservedPolicyOnlyReports(t *testing.T) {
	var events []Event
	l := newLimiter(t, NewMemory(100), Policy{Name: "new", Limit: PerMinute(1, 1), Observe: true},
		WithObserver(func(e Event) { events = append(events, e) }))
	for range 3 {
		if d := l.Allow(t.Context(), "a"); !d.Allowed || d.RetryAfter != 0 {
			t.Fatalf("got %+v, want everything allowed", d)
		}
	}
	if len(events) != 3 || !events[0].Allowed || events[1].Allowed || events[2].Allowed {
		t.Fatalf("reported %+v, want one allowed and two refused", events)
	}
}

func TestObserverLearnsWhereADecisionCameFrom(t *testing.T) {
	var last Event
	store := &remote{memory: NewMemory(100)}
	l := newLimiter(t, store, Policy{Name: "p", Limit: PerMinute(1, 1), Fallback: LocalShare(1)},
		WithObserver(func(e Event) { last = e }))
	for _, want := range []Source{SourceStore, SourceStore, SourceDenyCache} {
		if l.Allow(t.Context(), "a"); last.Source != want {
			t.Fatalf("got %+v, want source %q", last, want)
		}
	}
	store.err = errors.New("down")
	if l.Allow(t.Context(), "b"); last.Source != SourceFallback || last.Err == nil {
		t.Fatalf("got %+v, want the fallback and its reason", last)
	}
}

func TestImpossibleCostIsRefused(t *testing.T) {
	for _, lease := range []int{0, 2} {
		l := newLimiter(t, &remote{memory: NewMemory(100)}, Policy{Name: "p", Limit: PerMinute(1, 3), Lease: lease, Fallback: LocalShare(1)})
		l.Allow(t.Context(), "a")
		for _, n := range []int{-100, 0, 4} {
			if l.AllowN(t.Context(), "a", n).Allowed {
				t.Errorf("lease %d: cost %d was allowed", lease, n)
			}
		}
		if got := l.AllowN(t.Context(), "a", 2); !got.Allowed || got.Remaining != 0 {
			t.Errorf("lease %d: got %+v, want exactly the two events that are left", lease, got)
		}
	}
}

func TestPoliciesDoNotShareCounters(t *testing.T) {
	store := NewMemory(100)
	read := newLimiter(t, store, Policy{Name: "read", Limit: PerMinute(1, 1)})
	write := newLimiter(t, store, Policy{Name: "write", Limit: PerMinute(1, 1)})
	if !read.Allow(t.Context(), "a").Allowed || !write.Allow(t.Context(), "a").Allowed {
		t.Fatal("one policy used up the limit of another")
	}
}

func TestNewRefusesUnclearPolicies(t *testing.T) {
	for name, policy := range map[string]Policy{
		"no name":     {Limit: PerSecond(1, 1), Fallback: Refuse()},
		"colon":       {Name: "p:q", Limit: PerSecond(1, 1), Fallback: Refuse()},
		"no limit":    {Name: "p", Fallback: Refuse()},
		"huge lease":  {Name: "p", Limit: PerSecond(1, 5), Lease: 6, Fallback: Refuse()},
		"no fallback": {Name: "p", Limit: PerSecond(1, 1)},
	} {
		if _, err := New(&remote{}, policy); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
