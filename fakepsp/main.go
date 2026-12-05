package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/skolldire/go-engine/router"
	"github.com/skolldire/payout-router/fakepsp/internal/fakepsp"
)

func main() {
	name := flag.String("provider", "psp-a", "simulated provider name")
	listen := flag.String("listen", "127.0.0.1:8091", "listen address")
	delay := flag.Duration("delay", 500*time.Millisecond, "simulated visibility delay")
	journal := flag.String("journal", "", "durable local provider journal (defaults to .demo/<provider>.jsonl)")
	flag.Parse()
	if (*name != "psp-a" && *name != "psp-b" && *name != "psp-c") || *delay < 0 {
		log.Fatal("invalid simulated PSP settings")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *journal == "" {
		*journal = ".demo/" + *name + ".jsonl"
	}
	server, err := fakepsp.Open(*name, *delay, *journal)
	if err != nil {
		log.Fatal("simulator journal could not be opened")
	}
	defer server.Close()
	cfg := router.DefaultServerConfig()
	cfg.Listen = *listen
	cfg.ReadTimeout = 10 * time.Second
	if err := router.Serve(ctx, cfg, server.Handler()); err != nil {
		log.Fatal("simulated provider stopped with an error")
	}
}
