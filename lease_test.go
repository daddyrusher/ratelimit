package ratelimit

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// FuzzLease checks the promise of leases over every stretch of time for several
// processes that share a store.
func FuzzLease(f *testing.F) {
	f.Add(uint8(20), uint8(5), uint8(3), []byte{0, 0, 0, 1, 1, 0, 2, 2, 1, 0, 0, 3, 40, 1, 0})
	f.Add(uint8(4), uint8(4), uint8(4), []byte{0, 0, 0, 0, 1, 0, 0, 2, 0, 0, 3, 0, 255, 0, 0, 0, 0, 0})
	f.Add(uint8(100), uint8(30), uint8(2), []byte{0, 0, 9, 0, 1, 9, 9, 0, 1, 9, 1, 1})
	f.Fuzz(func(t *testing.T, burstIn, leaseIn, processesIn uint8, steps []byte) {
		limit := PerSecond(100, int(burstIn)%100+2)
		lease := int(leaseIn)%(limit.Burst-1) + 2
		processes := int(processesIn)%5 + 1
		steps = steps[:min(len(steps), 600)]

		synctest.Test(t, func(t *testing.T) {
			store := &remote{memory: NewMemory(1000)}
			var limiters []*Limiter
			for range processes {
				limiters = append(limiters, newLimiter(t, store, Policy{Name: "p", Limit: limit, Lease: lease, Fallback: Refuse()}))
			}
			type event struct {
				at   time.Time
				cost int
			}
			var passed []event
			for i := 0; i+2 < len(steps); i += 3 {
				time.Sleep(time.Duration(steps[i]) * time.Millisecond)
				n := int(steps[i+2])%min(limit.Burst, 8) + 1
				if !limiters[int(steps[i+1])%processes].AllowN(t.Context(), "a", n).Allowed {
					continue
				}
				now := time.Now()
				passed = append(passed, event{now, n})
				sum := 0
				for j := len(passed) - 1; j >= 0; j-- {
					sum += passed[j].cost
					most := limit.Burst + int(now.Sub(passed[j].at)/(10*time.Millisecond)) + processes*(lease-1)
					if sum > most {
						t.Fatalf("%d events within %v, want at most %d", sum, now.Sub(passed[j].at), most)
					}
				}
			}
		})
	})
}

// slow answers after a while, as a store across the network does.
type slow struct {
	store Store
	asked atomic.Int64
}

func (s *slow) Take(ctx context.Context, key string, limit Limit, n int) (Decision, error) {
	s.asked.Add(1)
	time.Sleep(time.Millisecond)
	return s.store.Take(ctx, key, limit, n)
}

func TestLeaseSparesTheStoreAndKeepsItsBoundUnderConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const processes, lease = 3, 50
		limit := PerSecond(1000, 500)
		store := &slow{store: NewMemory(1000)}
		var allowed atomic.Int64
		var wg sync.WaitGroup
		for range processes {
			l := newLimiter(t, store, Policy{Name: "p", Limit: limit, Lease: lease, Fallback: Refuse()})
			for range 20 {
				wg.Go(func() {
					for range 500 { // five seconds, six times the limit
						if l.Allow(t.Context(), "a").Allowed {
							allowed.Add(1)
						}
						time.Sleep(10 * time.Millisecond)
					}
				})
			}
		}
		start := time.Now()
		wg.Wait()
		fair := limit.Burst + int(time.Since(start)/time.Millisecond)
		got, asked := int(allowed.Load()), store.asked.Load()
		t.Logf("%d passed, limit is %d, the store was asked %d times", got, fair, asked)
		if most := fair + processes*(lease-1); got > most || got < fair*95/100 {
			t.Errorf("%d passed, want %d..%d", got, fair*95/100, most)
		}
		// However many requests come, a process asks for a batch and maybe for
		// the rest, then waits until a batch is available.
		if most := int64(2 * processes * (fair/lease + 1)); asked > most {
			t.Errorf("the store was asked %d times, want at most %d", asked, most)
		}
	})
}

func TestLeaseGivesOutTheRestOfTheLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &remote{memory: NewMemory(100)}
		l := newLimiter(t, store, Policy{Name: "p", Limit: PerSecond(1, 10), Lease: 7, Fallback: Refuse()})
		for i := range 10 { // a batch of 7, then the remaining 3
			if !l.Allow(t.Context(), "a").Allowed {
				t.Fatalf("request %d of 10 was refused", i+1)
			}
		}
		if store.asked != 3 {
			t.Errorf("the store was asked %d times, want 3", store.asked)
		}
		d := l.Allow(t.Context(), "a")
		if d.Allowed || d.RetryAfter != 7*time.Second || store.asked != 3 {
			t.Fatalf("got %+v, want a refusal until a batch is available", d)
		}
		time.Sleep(d.RetryAfter)
		if !l.Allow(t.Context(), "a").Allowed {
			t.Fatal("refused after RetryAfter")
		}
	})
}

// failing answers the first calls and then fails.
type failing struct {
	store Store
	left  int
}

func (f *failing) Take(ctx context.Context, key string, limit Limit, n int) (Decision, error) {
	if f.left--; f.left < 0 {
		return Decision{}, errors.New("down")
	}
	return f.store.Take(ctx, key, limit, n)
}

func TestLeaseUsesTheFallbackWhenRefillFailsHalfway(t *testing.T) {
	memory := NewMemory(100)
	limit := PerMinute(5, 20)
	take(t, memory, "p:a", limit, 17) // less than a batch is left
	l := newLimiter(t, &failing{store: memory, left: 1}, Policy{Name: "p", Limit: limit, Lease: 10, Fallback: LocalShare(2)})
	for i := range 5 {
		if !l.Allow(t.Context(), "a").Allowed {
			t.Fatalf("request %d was refused, but the local share is 10", i)
		}
	}
}

func TestUnspentLeaseExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &remote{memory: NewMemory(100)}
		l := newLimiter(t, store, Policy{Name: "p", Limit: PerSecond(10, 10), Lease: 5, Fallback: Refuse()})
		l.Allow(t.Context(), "a")
		time.Sleep(time.Second)
		l.Allow(t.Context(), "a")
		if store.asked != 2 {
			t.Fatalf("the store was asked %d times, want 2: the first lease is over", store.asked)
		}
	})
}
