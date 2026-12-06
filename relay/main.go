package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/skolldire/payout-router/relay/internal/config"
	"github.com/skolldire/payout-router/relay/internal/run"
)

func main() {
	if len(os.Args) != 1 {
		log.Fatal("relay accepts no arguments; use the consumer executable for SQS consumption")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	path := os.Getenv("PAYOUT_CONFIG")
	if path == "" {
		path = "configs/local.yaml"
	}
	settings, err := config.Load(ctx, path)
	if err != nil {
		log.Fatal("configuration load failed: ", err)
	}
	if err := settings.Validate(); err != nil {
		log.Fatal("configuration rejected: ", err)
	}
	if err := run.PublishOutbox(ctx, settings); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("process failed (%T)", err)
	}
}
