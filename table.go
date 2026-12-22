package ratelimit

import (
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

// table maps keys to moments in ticks since its creation. An entry whose moment
// has passed means nothing and may disappear. The number of keys is bounded.
type table struct {
	start       time.Time
	seed        maphash.Seed
	keysInShard int
	shards      [shardCount]shard
}

type shard struct {
	mu sync.Mutex
	at map[string]int64
	_  [48]byte // keeps the locks of neighbouring shards off one cache line
}

func newTable(maxKeys int) *table {
	t := &table{
		start:       time.Now(),
		seed:        maphash.MakeSeed(),
		keysInShard: max(1, maxKeys/shardCount),
	}
	for i := range t.shards {
		t.shards[i].at = make(map[string]int64)
	}
	return t
}

func (t *table) now() int64 { return toTicks(time.Since(t.start)) }

func (t *table) shard(key string) *shard {
	return &t.shards[maphash.String(t.seed, key)%shardCount]
}

// get returns the moment stored for key, zero if there is none.
func (t *table) get(key string) int64 {
	s := t.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.at[key]
}

func (t *table) set(key string, at int64) {
	s := t.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.set(key, at, t.now(), t.keysInShard)
}

// set stores the moment. For a new key it first removes expired entries from a
// random sample and, if the shard is still full, the sampled entry closest to
// expiry. The caller holds the lock.
func (s *shard) set(key string, at, now int64, capacity int) {
	if _, known := s.at[key]; !known {
		seen := 0
		var oldest string
		var oldestAt int64
		for k, v := range s.at { // Go starts at a random entry
			if v <= now {
				delete(s.at, k)
			} else if oldestAt == 0 || v < oldestAt {
				oldest, oldestAt = k, v
			}
			if seen++; seen == sampled {
				break
			}
		}
		if len(s.at) >= capacity {
			delete(s.at, oldest)
		}
	}
	s.at[key] = at
}

func (t *table) len() int {
	total := 0
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		total += len(s.at)
		s.mu.Unlock()
	}
	return total
}
