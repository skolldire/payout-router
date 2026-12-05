package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/skolldire/payout-router/consumer/internal/config"
	"github.com/skolldire/payout-router/consumer/internal/run"
)

func main() {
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
	if err := run.ConsumeEvents(ctx, settings); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("process failed (%T)", err)
	}
}
