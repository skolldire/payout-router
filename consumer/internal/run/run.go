package run

import (
	"context"

	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/payout-router/consumer/internal/adapters/postgres"
	sqsevents "github.com/skolldire/payout-router/consumer/internal/adapters/sqs"
	"github.com/skolldire/payout-router/consumer/internal/config"
)

func ConsumeEvents(ctx context.Context, c config.Settings) error {
	session, err := core.Load(ctx, c.AWS)
	if err != nil {
		return err
	}
	pool, err := c.OpenDB(ctx, session)
	if err != nil {
		return err
	}
	defer pool.Close()
	cfg := queue.DefaultConfig()
	cfg.Name = c.Queue
	q, err := queue.New(session, cfg, queue.Dependencies{})
	if err != nil {
		return err
	}
	return sqsevents.Consume(ctx, q, postgres.New(pool))
}
