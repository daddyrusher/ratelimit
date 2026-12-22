package ratelimit

import (
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func take(t testing.TB, s Store, key string, limit Limit, n int) Decision {
	t.Helper()
	d, err := s.Take(t.Context(), key, limit, n)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestMemoryRefills(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, limit := NewMemory(1000), PerSecond(10, 3)
		for want := 2; want >= 0; want-- {
			if d := take(t, m, "a", limit, 1); !d.Allowed || d.Remaining != want {
				t.Fatalf("got %+v, want allowed with %d remaining", d, want)
			}
		}
		d := take(t, m, "a", limit, 1)
		if d.Allowed || d.RetryAfter != 100*time.Millisecond || d.ResetAfter != 300*time.Millisecond {
			t.Fatalf("got %+v, want a refusal for 100ms", d)
		}
		if !take(t, m, "b", limit, 1).Allowed {
			t.Fatal("one key used up the limit of another")
		}
		time.Sleep(d.RetryAfter)
		if !take(t, m, "a", limit, 1).Allowed {
			t.Fatal("refused after RetryAfter")
		}
	})
}

func TestMemoryRejectsImpossibleRequests(t *testing.T) {
	m := NewMemory(1000)
	for _, n := range []int{-1, 0, 4} {
		if _, err := m.Take(t.Context(), "a", PerSecond(1, 3), n); !errors.Is(err, ErrCost) {
			t.Errorf("cost %d: got %v, want ErrCost", n, err)
		}
	}
	if _, err := m.Take(t.Context(), "a", Limit{}, 1); err == nil {
		t.Error("an invalid limit was accepted")
	}
}

func TestMemoryKeepsTheLimitUnderConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, limit := NewMemory(1000), PerSecond(100, 50)
		var allowed atomic.Int64
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				for range 100 { // one second in total
					if take(t, m, "a", limit, 1).Allowed {
						allowed.Add(1)
					}
					time.Sleep(10 * time.Millisecond)
				}
			})
		}
		wg.Wait()
		// The last request is made after 990ms.
		if got := allowed.Load(); got != 50+99 {
			t.Fatalf("%d passed, want 149", got)
		}
	})
}

func TestMemoryDoesNotGrowWithTheNumberOfKeys(t *testing.T) {
	const maxKeys = 10_000
	m, limit := NewMemory(maxKeys), PerMinute(1, 1)
	for i := range 1_000_000 {
		take(t, m, strconv.Itoa(i), limit, 1)
	}
	if got := m.tats.len(); got > maxKeys {
		t.Fatalf("%d keys are kept, want at most %d", got, maxKeys)
	}
}

func TestMemoryForgetsExpiredKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, limit := NewMemory(1_000_000), PerSecond(1, 1)
		for i := range 100 {
			for j := range 1000 {
				take(t, m, strconv.Itoa(i*1000+j), limit, 1)
			}
			time.Sleep(time.Second)
		}
		if got := m.tats.len(); got > 5000 {
			t.Fatalf("%d keys are kept, only 1000 were in use at once", got)
		}
	})
}
