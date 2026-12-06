package sqs

import (
	"context"
	"errors"

	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/payout-router/consumer/internal/app"
)

type Consumer interface {
	ApplyOnce(context.Context, app.Event) error
}

func Consume(ctx context.Context, q queue.Queue, store Consumer) error {
	return queue.ConsumeJSON(ctx, q, func(ctx context.Context, m queue.Message[app.Event]) error {
		err := store.ApplyOnce(ctx, m.Body)
		if errors.Is(err, app.ErrInvalid) {
			return queue.Permanent(err)
		}
		return err
	}, queue.DefaultConsumeOptions())
}
