package main

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
)

type config struct {
	httpAddr  string
	grpcAddr  string
	adminAddr string // metrics and probes, not for clients
	redis     *redis.Options
	rate      int // per second, also the size of the burst unless burst is set
	burst     int
	lease     int
	replicas  int // the most replicas that ever run at once
}

func loadConfig(getenv func(string) string) (config, error) {
	var errs []error
	text := func(name, fallback string) string {
		if v := getenv(name); v != "" {
			return v
		}
		return fallback
	}
	number := func(name string, fallback int) int {
		n, err := strconv.Atoi(text(name, strconv.Itoa(fallback)))
		if err != nil || n <= 0 {
			errs = append(errs, fmt.Errorf("%s must be a positive number, got %q", name, getenv(name)))
		}
		return n
	}
	c := config{
		httpAddr:  text("HTTP_ADDR", ":8080"),
		grpcAddr:  text("GRPC_ADDR", ":9090"),
		adminAddr: text("ADMIN_ADDR", ":8081"),
		rate:      number("RATE", 100),
		lease:     number("LEASE", 10),
		replicas:  number("MAX_REPLICAS", 10),
	}
	c.burst = number("BURST", c.rate)

	// rediss:// turns on TLS, the password can be a part of the URL.
	options, err := redis.ParseURL(text("REDIS_URL", "redis://localhost:6379"))
	if err != nil {
		// The error of the parser may quote the URL together with the password.
		errs = append(errs, errors.New("REDIS_URL is not a valid redis:// or rediss:// URL"))
	} else {
		options.MaxRetries = -1 // a repeated command would count twice
		options.ContextTimeoutEnabled = true
		c.redis = options
	}
	return c, errors.Join(errs...)
}
