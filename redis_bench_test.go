package ratelimit

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"
)

// The textbook token bucket: two fields per key.
var tokenBucketScript = redis.NewScript(`
local interval, burst, cost = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local time = redis.call('TIME')
local now = (time[1] - 1767225600) * 8000000 + time[2] * 8
local state = redis.call('HMGET', KEYS[1], 'level', 'last')
local level = math.min(burst * interval, (tonumber(state[1]) or burst * interval) + now - (tonumber(state[2]) or now))
local allowed = level >= cost * interval
if allowed then level = level - cost * interval end
redis.call('HSET', KEYS[1], 'level', string.format('%.0f', level), 'last', string.format('%.0f', now))
redis.call('PEXPIRE', KEYS[1], math.ceil(burst * interval / 8000))
return {allowed and 1 or 0, math.floor(level / interval)}`)

// BenchmarkRedis compares algorithms by the cost of one decision, network
// included. INCREX counts in fixed windows and can let through twice the limit.
func BenchmarkRedis(b *testing.B) {
	limit := PerSecond(1000, 1000)
	client := newClient(b, addr(b))
	store, err := NewRedis(client, patient)
	if err != nil {
		b.Fatal(err)
	}
	for name, take := range map[string]func(context.Context, string) error{
		"gcra": func(ctx context.Context, key string) error {
			_, err := store.Take(ctx, key, limit, 1)
			return err
		},
		"token bucket": func(ctx context.Context, key string) error {
			return tokenBucketScript.Run(ctx, client, []string{key}, limit.interval(), limit.Burst, 1).Err()
		},
		"increx": func(ctx context.Context, key string) error {
			return client.Do(ctx, "INCREX", key, "UBOUND", limit.Burst, "PX", 1000, "ENX").Err()
		},
	} {
		b.Run(name, func(b *testing.B) {
			var next atomic.Int64
			b.SetParallelism(10)
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if err := take(b.Context(), name+":"+strconv.FormatInt(next.Add(1)%10_000, 10)); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
			used, err := client.MemoryUsage(b.Context(), name+":1").Result()
			if err == nil {
				b.ReportMetric(float64(used), "bytes/key")
			}
		})
	}
}
