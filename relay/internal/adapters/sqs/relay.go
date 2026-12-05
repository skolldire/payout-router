package sqs

import (
	"context"
	"errors"
	"time"

	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/go-engine/database/atomic"
	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/go-engine/outbox/postgres"
)

func Relay(ctx context.Context, pool *atomic.Pool, q queue.Queue) error {
	cfg := outbox.Config{BatchSize: 10, MaxAttempts: 20, LeaseDuration: 60 * time.Second, LeaseMargin: time.Second,
		PublishTimeout: 3 * time.Second, AckTimeout: 2 * time.Second, PollInterval: 100 * time.Millisecond, MaxEventBytes: 8192}
	storeCfg := postgres.DefaultStoreConfig()
	storeCfg.LeaseDuration = cfg.LeaseDuration
	store, err := postgres.NewStore(pool, storeCfg)
	if err != nil {
		return err
	}
	return outbox.Dispatch(ctx, cfg, outbox.Dependencies{Store: store, NextAttempt: func(attempt int, _ error) (time.Time, bool) {
		return time.Now().Add(time.Second * time.Duration(1<<min(attempt, 5))), false
	}, Publisher: outbox.PublisherFunc(func(ctx context.Context, e outbox.Event) error {
		_, err := q.Send(ctx, e.Body, map[string]string{"event_id": e.ID, "topic": e.Topic})
		if err != nil {
			return errors.Join(outbox.ErrPublishUnknown, err)
		}
		return nil
	})})
}
