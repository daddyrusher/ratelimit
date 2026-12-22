package ratelimit

import "time"

// tick is the unit of all calculations. Whole ticks keep the arithmetic exact,
// both here and in Redis, whose Lua numbers hold integers only up to 2^53:
// at 125ns that is 35 years.
const tick = 125 * time.Nanosecond

func toTicks(d time.Duration) int64   { return int64(d / tick) }
func fromTicks(t int64) time.Duration { return time.Duration(t) * tick }

// interval is the time one event uses up. It is rounded up, so rounding can
// only make a limit stricter: by at most 0.13% at 10,000 events per second.
func (l Limit) interval() int64 {
	perEvent := int64(l.Rate) * int64(tick)
	return (int64(l.Period) + perEvent - 1) / perEvent
}

// gcra decides whether cost events fit into the limit at time now.
//
// Its whole state is one number, the theoretical arrival time (tat): the moment
// when the burst is available in full again. A tat in the past, including zero,
// means a key that has not been used recently. gcra.lua does the same in Redis.
func gcra(tat, now, interval, burst, cost int64) (next int64, d Decision) {
	capacity := burst * interval
	// A tat beyond now+capacity is left over from a larger limit, or the clock
	// was set back. Without the upper bound the key could stay blocked for long.
	// The caller stores a corrected tat even after a refusal, or the bound would
	// move along with now.
	tat = min(max(tat, now), now+capacity)

	next = tat + cost*interval
	if wait := next - capacity - now; wait > 0 {
		return tat, Decision{
			Remaining:  int((now + capacity - tat) / interval),
			RetryAfter: fromTicks(wait),
			ResetAfter: fromTicks(tat - now),
		}
	}
	return next, Decision{
		Allowed:    true,
		Remaining:  int((now + capacity - next) / interval),
		ResetAfter: fromTicks(next - now),
	}
}
