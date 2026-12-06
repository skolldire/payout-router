package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/skolldire/payout-router/reconciler/internal/config"
	"github.com/skolldire/payout-router/reconciler/internal/run"
)

func main() {
	role := "reconciler"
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
	if err := settings.Validate(role); err != nil {
		log.Fatal("configuration rejected: ", err)
	}
	if err := run.PollReconciliation(ctx, settings); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("process failed (%T)", err)
	}
}
