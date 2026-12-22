package ratelimit

import "context"

// leases hands out events that were taken from the store in batches.
//
// Every process holds at most batch-1 unspent events per client, so together
// all processes let through at most Burst + Rate*T/Period + processes*(batch-1).
type leases struct {
	batch   int
	limit   Limit
	clients *table[*lease]
}

type lease struct {
	// busy is a lock held while the store is asked. Otherwise all requests of a
	// busy client would find the lease empty at once and take a batch each. It
	// is a channel so that a waiting request can give up.
	busy  chan struct{}
	left  int
	until int64
	// emptyUntil is when the store has a whole batch again after the lease got
	// only the rest of the limit.
	emptyUntil int64
	last       Decision // the latest answer of the store
}

func newLeases(batch int, limit Limit, maxKeys int) *leases {
	return &leases{batch: batch, limit: limit, clients: newTable[*lease](maxKeys)}
}

// of returns the lease of a client, a new one if there is none. If the table is
// full, a lease in use can be dropped. Its unspent events are then lost, or
// spent by requests that already wait for it.
func (l *leases) of(key string) *lease {
	c := l.clients
	s := c.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.entries[key]; ok {
		return e.value
	}
	now := c.now()
	fresh := &lease{busy: make(chan struct{}, 1)}
	s.set(key, entry[*lease]{now + l.lifetime(), fresh}, now, c.keysInShard)
	return fresh
}

// lifetime is how long unspent events stay valid: by then the client would have
// its full burst again anyway.
func (l *leases) lifetime() int64 { return int64(l.limit.Burst) * l.limit.interval() }

func (l *lease) lock(ctx context.Context) error {
	select {
	case l.busy <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *lease) unlock() { <-l.busy }

// spend takes n events from the lease if it has them.
func (l *leases) spend(own *lease, n int) (Decision, bool) {
	if l.clients.now() >= own.until {
		own.left = 0
	}
	if own.left < n {
		return Decision{}, false
	}
	own.left -= n
	d := own.last
	d.Remaining += own.left
	return d, true
}

// usedUp refuses n events if the store cannot have a whole batch yet. Larger
// requests than a batch are for the store to decide.
func (l *leases) usedUp(own *lease, n int) (Decision, bool) {
	wait := own.emptyUntil - l.clients.now()
	if wait <= 0 || n-own.left > l.batch {
		return Decision{}, false
	}
	return Decision{
		Remaining:  own.left,
		RetryAfter: fromTicks(wait),
		ResetAfter: fromTicks(wait + int64(l.limit.Burst-l.batch)*l.limit.interval()),
	}, true
}

// refill takes a batch from the store, or as much of it as the limit still
// allows, and spends n events of it. The caller holds the lock of the lease.
//
// Once the limit is used up, the client has to wait for a whole batch. If it
// could come back for every single event, a client over its limit would make the
// process ask the store all the time, which a lease is there to avoid.
func (l *leases) refill(ctx context.Context, store Store, key string, own *lease, n int) (Decision, error) {
	asked := l.clients.now()
	missing := n - own.left
	want := max(missing, l.batch)
	d, err := store.Take(ctx, key, l.limit, want)
	if err == nil && !d.Allowed && d.Remaining >= missing {
		want = d.Remaining
		batchAt := asked + toTicks(d.RetryAfter) + int64(want)*l.limit.interval()
		if d, err = store.Take(ctx, key, l.limit, want); err == nil {
			own.emptyUntil = batchAt
		}
	}
	if err != nil || !d.Allowed {
		return d, err
	}
	own.left += want - n
	own.last = d
	now := l.clients.now()
	own.until = now + l.lifetime()
	l.clients.set(key, entry[*lease]{own.until, own})
	d.Remaining += own.left
	return d, nil
}
