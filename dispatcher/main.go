package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/skolldire/payout-router/dispatcher/internal/config"
	"github.com/skolldire/payout-router/dispatcher/internal/run"
)

func main() {
	role := "dispatcher"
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
	if err := run.PollDispatch(ctx, settings); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("process failed (%T)", err)
	}
}
