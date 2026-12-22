package ratelimit

import "context"

// Memory is a Store within one process. It needs no background goroutine.
type Memory struct {
	tats *table[struct{}]
}

// NewMemory returns a store that remembers about maxKeys keys at most. Beyond
// that it forgets keys that have used little of their limit, which gives them
// a full burst again.
func NewMemory(maxKeys int) *Memory {
	return &Memory{tats: newTable[struct{}](maxKeys)}
}

// Take implements Store.
func (m *Memory) Take(_ context.Context, key string, limit Limit, n int) (Decision, error) {
	if err := limit.Validate(); err != nil {
		return Decision{}, err
	}
	if n < 1 || n > limit.Burst {
		return Decision{}, ErrCost
	}
	s := m.tats.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	// Read inside the lock, so that time never goes back between two requests.
	now := m.tats.now()
	stored := s.entries[key].until
	next, d := gcra(stored, now, limit.interval(), int64(limit.Burst), int64(n))
	if d.Allowed || next < stored {
		s.set(key, entry[struct{}]{until: next}, now, m.tats.keysInShard)
	}
	return d, nil
}
