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

// table maps keys to values that expire at a moment counted in ticks since the
// creation of the table. Expired entries may still be returned until they are
// removed. The number of keys is bounded.
type table[V any] struct {
	start       time.Time
	seed        maphash.Seed
	keysInShard int
	shards      [shardCount]shard[V]
}

type entry[V any] struct {
	until int64
	value V
}

type shard[V any] struct {
	mu      sync.Mutex
	entries map[string]entry[V]
	_       [48]byte // keeps the locks of neighbouring shards off one cache line
}

func newTable[V any](maxKeys int) *table[V] {
	t := &table[V]{
		start:       time.Now(),
		seed:        maphash.MakeSeed(),
		keysInShard: max(1, maxKeys/shardCount),
	}
	for i := range t.shards {
		t.shards[i].entries = make(map[string]entry[V])
	}
	return t
}

func (t *table[V]) now() int64 { return toTicks(time.Since(t.start)) }

func (t *table[V]) shard(key string) *shard[V] {
	return &t.shards[maphash.String(t.seed, key)%shardCount]
}

func (t *table[V]) get(key string) (entry[V], bool) {
	s := t.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.entries[key]
	return e, ok
}

func (t *table[V]) set(key string, e entry[V]) {
	s := t.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.set(key, e, t.now(), t.keysInShard)
}

// set stores the entry. For a new key it first removes expired entries from a
// random sample and, if the shard is still full, the sampled entry closest to
// expiry. The caller holds the lock.
func (s *shard[V]) set(key string, e entry[V], now int64, capacity int) {
	if _, known := s.entries[key]; !known {
		seen := 0
		var oldest string
		var oldestUntil int64
		for k, v := range s.entries { // Go starts at a random entry
			if v.until <= now {
				delete(s.entries, k)
			} else if oldestUntil == 0 || v.until < oldestUntil {
				oldest, oldestUntil = k, v.until
			}
			if seen++; seen == sampled {
				break
			}
		}
		if len(s.entries) >= capacity {
			delete(s.entries, oldest)
		}
	}
	s.entries[key] = e
}

func (t *table[V]) len() int {
	total := 0
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		total += len(s.entries)
		s.mu.Unlock()
	}
	return total
}
