package ratelimit

import (
	"testing"
	"time"
)

// tokenBucket is the textbook algorithm, exact because it counts tokens in
// units of 1/interval.
type tokenBucket struct {
	level, last int64
}

func (b *tokenBucket) take(now, interval, burst, cost int64) bool {
	b.level = min(burst*interval, b.level+now-b.last)
	b.last = now
	if b.level < cost*interval {
		return false
	}
	b.level -= cost * interval
	return true
}

// FuzzGCRA checks the promise of Limit over every stretch of time and that GCRA
// takes the same decisions as a token bucket.
func FuzzGCRA(f *testing.F) {
	f.Add(uint16(1), uint8(1), []byte{0, 0, 1, 0, 2, 0})
	f.Add(uint16(100), uint8(10), []byte{0, 3, 0, 9, 50, 1, 255, 2, 0, 9})
	f.Add(uint16(3), uint8(255), []byte{1, 1, 1, 1, 1, 1, 1, 1})
	f.Fuzz(func(t *testing.T, intervalIn uint16, burstIn uint8, steps []byte) {
		interval, burst := int64(intervalIn)+1, int64(burstIn)+1
		steps = steps[:min(len(steps), 400)]

		type event struct{ at, cost int64 }
		var passed []event
		now, tat := int64(1_000_000), int64(0)
		bucket := tokenBucket{level: burst * interval, last: now}

		for i := 0; i+1 < len(steps); i += 2 {
			now += int64(steps[i]) * interval / 16
			cost := int64(steps[i+1])%burst + 1

			next, d := gcra(tat, now, interval, burst, cost)
			if want := bucket.take(now, interval, burst, cost); d.Allowed != want {
				t.Fatalf("step %d: gcra says %v, token bucket %v", i, d.Allowed, want)
			}
			if want := bucket.level / interval; int64(d.Remaining) != want {
				t.Fatalf("step %d: %d remaining, token bucket has %d", i, d.Remaining, want)
			}
			if !d.Allowed {
				wait := toTicks(d.RetryAfter)
				if _, early := gcra(next, now+wait-1, interval, burst, cost); early.Allowed {
					t.Fatalf("step %d: passes before RetryAfter", i)
				}
				if _, onTime := gcra(next, now+wait, interval, burst, cost); !onTime.Allowed {
					t.Fatalf("step %d: refused after waiting for RetryAfter", i)
				}
			}
			tat = next
			if !d.Allowed {
				continue
			}
			passed = append(passed, event{now, cost})
			var sum int64
			for j := len(passed) - 1; j >= 0; j-- {
				sum += passed[j].cost
				if most := burst + (now-passed[j].at)/interval; sum > most {
					t.Fatalf("%d events within %d ticks, limit is %d", sum, now-passed[j].at, most)
				}
			}
		}
	})
}

func TestKeyRecoversWhenLimitShrinksOrClockIsSetBack(t *testing.T) {
	limit := PerSecond(10, 5)
	farAhead := toTicks(24 * time.Hour)
	_, d := gcra(farAhead, 0, limit.interval(), int64(limit.Burst), 1)
	if d.Allowed || d.RetryAfter > 100*time.Millisecond {
		t.Fatalf("got %+v, want a wait of one event at most", d)
	}
}

func TestRetryAfterHoldsAfterTheLimitShrinks(t *testing.T) {
	stores := map[string]Store{"memory": NewMemory(100), "redis": newRedis(t, newClient(t, addr(t)), patient)}
	for name, store := range stores {
		before, after := Limit{Rate: 10, Period: time.Hour, Burst: 100}, PerSecond(100, 5)
		take(t, store, "shrink", before, 100)
		d := take(t, store, "shrink", after, 1)
		if d.Allowed || d.RetryAfter > 10*time.Millisecond {
			t.Fatalf("%s: got %+v, want a refusal for one event", name, d)
		}
		time.Sleep(d.RetryAfter + time.Millisecond)
		if d := take(t, store, "shrink", after, 1); !d.Allowed {
			t.Fatalf("%s: refused after RetryAfter: %+v", name, d)
		}
	}
}

func TestIntervalNeverLoosensTheLimit(t *testing.T) {
	for _, rate := range []int{1, 3, 7, 999, 1000, 10_000, 30_000, 1_000_000} {
		limit := PerSecond(rate, 1)
		perSecond := toTicks(time.Second) / limit.interval()
		if perSecond > int64(rate) {
			t.Errorf("rate %d: %d events per second pass", rate, perSecond)
		}
		if rate <= 10_000 && float64(perSecond) < float64(rate)*0.998-1 {
			t.Errorf("rate %d: only %d events per second pass", rate, perSecond)
		}
	}
}

func TestValidate(t *testing.T) {
	for name, limit := range map[string]Limit{
		"zero":               {},
		"negative rate":      PerSecond(-1, 1),
		"no burst":           PerSecond(1, 0),
		"too fast":           PerSecond(2_000_000, 1),
		"period too long":    {Rate: 1, Period: 400 * 24 * time.Hour, Burst: 1},
		"refill takes years": {Rate: 1, Period: 24 * time.Hour, Burst: 1000},
		"huge burst":         PerSecond(1, 1<<62),
	} {
		if limit.Validate() == nil {
			t.Errorf("%s: %+v was accepted", name, limit)
		}
	}
	for _, limit := range []Limit{PerSecond(1, 1), PerMinute(5, 20), PerSecond(1_000_000, 1_000_000)} {
		if err := limit.Validate(); err != nil {
			t.Errorf("%+v: %v", limit, err)
		}
	}
}
