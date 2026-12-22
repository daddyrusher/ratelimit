package ratelimit

import (
	"strconv"
	"sync/atomic"
	"testing"
)

func BenchmarkMemory(b *testing.B) {
	limit := PerSecond(1000, 1000)
	b.Run("one key", func(b *testing.B) {
		m := NewMemory(100_000)
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_, _ = m.Take(b.Context(), "client", limit, 1)
			}
		})
	})
	b.Run("many keys", func(b *testing.B) {
		m := NewMemory(100_000)
		keys := make([]string, 1<<16)
		for i := range keys {
			keys[i] = "client:" + strconv.Itoa(i)
		}
		var start atomic.Uint32
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for i := start.Add(7919); pb.Next(); i++ {
				_, _ = m.Take(b.Context(), keys[i%(1<<16)], limit, 1)
			}
		})
	})
}
