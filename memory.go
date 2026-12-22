package ratelimit

import (
	"context"
	"hash/maphash"
	"sync"
	"time"
)

const (
	shardCount = 64
	// sampled is how many entries are checked for expiry when a key is added.
	// Removing more than one per insertion keeps expired keys from piling up.
	sampled = 8
)

// Memory is a Store within one process. It needs no background goroutine.
type Memory struct {
	start       time.Time
	seed        maphash.Seed
	keysInShard int
	shards      [shardCount]shard
}

type shard struct {
	mu  sync.Mutex
	tat map[string]int64
	_   [48]byte // keeps the locks of neighbouring shards off one cache line
}

// NewMemory returns a store that remembers about maxKeys keys at most. Beyond
// that it forgets keys that have used the least of their limit, which gives
// them a full burst again.
func NewMemory(maxKeys int) *Memory {
	m := &Memory{
		start:       time.Now(),
		seed:        maphash.MakeSeed(),
		keysInShard: max(1, maxKeys/shardCount),
	}
	for i := range m.shards {
		m.shards[i].tat = make(map[string]int64)
	}
	return m
}

// Take implements Store.
func (m *Memory) Take(_ context.Context, key string, limit Limit, n int) (Decision, error) {
	if err := limit.Validate(); err != nil {
		return Decision{}, err
	}
	if n < 1 || n > limit.Burst {
		return Decision{}, ErrCost
	}
	s := &m.shards[maphash.String(m.seed, key)%shardCount]

	s.mu.Lock()
	defer s.mu.Unlock()
	// Read inside the lock, so that time never goes back between two requests.
	now := toTicks(time.Since(m.start))
	tat, known := s.tat[key]
	next, d := gcra(tat, now, limit.interval(), int64(limit.Burst), int64(n))
	if d.Allowed {
		if !known {
			s.makeRoom(now, m.keysInShard)
		}
		s.tat[key] = next
	}
	return d, nil
}

// makeRoom removes expired entries from a random sample and, if the shard is
// still full, the sampled entry closest to expiry.
func (s *shard) makeRoom(now int64, capacity int) {
	seen := 0
	var oldest string
	var oldestTAT int64
	for key, tat := range s.tat { // Go starts at a random entry
		if tat <= now {
			delete(s.tat, key)
		} else if oldestTAT == 0 || tat < oldestTAT {
			oldest, oldestTAT = key, tat
		}
		if seen++; seen == sampled {
			break
		}
	}
	if len(s.tat) >= capacity {
		delete(s.tat, oldest)
	}
}

func (m *Memory) len() int {
	total := 0
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.Lock()
		total += len(s.tat)
		s.mu.Unlock()
	}
	return total
}
