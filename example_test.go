package ratelimit_test

import (
	"context"
	"fmt"
	"log"

	"github.com/redis/go-redis/v9"

	"github.com/daddyrusher/ratelimit"
)

func Example() {
	limiter, err := ratelimit.New(ratelimit.NewMemory(100_000), ratelimit.Policy{
		Name:  "mail",
		Limit: ratelimit.PerMinute(6, 2),
	})
	if err != nil {
		log.Fatal(err)
	}
	for range 3 {
		d := limiter.Allow(context.Background(), "alice")
		fmt.Println(d.Allowed, d.RetryAfter.Round(1e9))
	}
	// Output:
	// true 0s
	// true 0s
	// false 10s
}

// All replicas that use the same Redis share the limit.
func ExampleNewRedis() {
	client := redis.NewClient(&redis.Options{
		Addr:                  "localhost:6379",
		MaxRetries:            -1,   // a repeated command would count twice
		ContextTimeoutEnabled: true, // or a frozen Redis would delay every request
	})
	store, err := ratelimit.NewRedis(client, ratelimit.RedisOptions{})
	if err != nil {
		log.Fatal(err)
	}
	limiter, err := ratelimit.New(store, ratelimit.Policy{
		Name:     "api",
		Limit:    ratelimit.PerSecond(100, 200),
		Fallback: ratelimit.LocalShare(10), // at most ten replicas
	})
	if err != nil {
		log.Fatal(err)
	}
	if d := limiter.Allow(context.Background(), "alice"); !d.Allowed {
		fmt.Println("retry after", d.RetryAfter)
	}
}
