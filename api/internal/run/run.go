package run

import (
	"context"
	"time"

	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/router"
	"github.com/skolldire/payout-router/api/internal/adapters/httpapi"
	"github.com/skolldire/payout-router/api/internal/adapters/postgres"
	"github.com/skolldire/payout-router/api/internal/config"
)

func ServeHTTP(ctx context.Context, c config.Settings) error {
	role := "api"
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
	h, err := httpapi.New(store, store, pool.DB().PingContext, c.AllowedHosts...)
	if err != nil {
		return err
	}
	cfg := router.DefaultServerConfig()
	cfg.Listen = c.Listen
	cfg.ReadTimeout = 10 * time.Second
	cfg.MaxHeaderBytes = 16 << 10
	return router.Serve(ctx, cfg, h)

}
