package run

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/logging"
	"github.com/skolldire/payout-router/reconciler/internal/adapters/postgres"
	"github.com/skolldire/payout-router/reconciler/internal/adapters/psphttp"
	"github.com/skolldire/payout-router/reconciler/internal/app"
	"github.com/skolldire/payout-router/reconciler/internal/config"
	"github.com/skolldire/payout-router/reconciler/internal/domain/payout"
)

func PollReconciliation(ctx context.Context, c config.Settings) error {
	role := "reconciler"
	var session *core.Session
	if c.RDSIAM {
		var err error
		session, err = core.Load(ctx, c.AWS)
		if err != nil {
			return err
		}
	}
	pool, err := c.OpenDB(ctx, role, session)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := postgres.New(pool)
	log, err := logging.New(logging.DefaultConfig(), logging.Dependencies{Output: os.Stderr})
	if err != nil {
		return err
	}
	urls := make(map[payout.Provider]string, len(c.Providers))
	for _, p := range c.Providers {
		urls[p.Name] = p.URL
	}
	gateway, err := psphttp.NewGateway(urls, c.Capacity, c.AttemptTimeout, c.Visibility)
	if err != nil {
		return err
	}
	defer gateway.Close()
	worker := app.NewWorker(store, gateway, c.Poll, c.Review)
	handle := worker.Reconcile
	var wg sync.WaitGroup
	for range c.Capacity {
		wg.Go(func() {
			for ctx.Err() == nil {
				claims, err := store.Claim(ctx, 1, c.Lease)
				if len(claims) == 1 && err == nil {
					process(ctx, claims[0], handle, log)
					continue
				}
				if err != nil && ctx.Err() == nil {
					log.Warn("claim failed", "role", role, "error_type", typeOf(err))
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(c.Poll):
				}
			}
		})
	}
	wg.Wait()
	return nil

}

func process(ctx context.Context, claim app.Claim, handle func(context.Context, app.Claim) error, log *slog.Logger) {
	defer func() {
		if recover() != nil {
			log.Error("worker panicked; claim left for recovery")
		}
	}()
	if err := handle(ctx, claim); err != nil && ctx.Err() == nil && !errors.Is(err, app.ErrStale) {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			log.Warn("work database operation failed", "sql_state", pgErr.Code, "table", pgErr.TableName)
			return
		}
		log.Debug("work ended with an error", "error_type", typeOf(err))
	}
}
func typeOf(err error) string { return fmt.Sprintf("%T", err) }
