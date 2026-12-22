// Command demo is a small service with rate limits on HTTP and gRPC.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	config, err := loadConfig(os.Getenv)
	if err == nil {
		err = run(ctx, config)
	}
	if err != nil {
		slog.Error("demo stopped", "error", err)
		os.Exit(1)
	}
}
