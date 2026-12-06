package postgres

import (
	"context"
	"database/sql"
	"time"

	"github.com/skolldire/go-engine/inbox/postgres"
	"github.com/skolldire/payout-router/consumer/internal/app"
	"github.com/skolldire/payout-router/consumer/internal/domain/payout"
)

func (s *Store) ApplyOnce(ctx context.Context, e app.Event) error {
	switch e.State {
	case payout.Unknown, payout.Succeeded, payout.Failed:
	default:
		return app.ErrInvalid
	}
	if !app.ValidTenant(e.Tenant) || e.PayoutID == "" || e.Version < 1 ||
		e.ID != app.Identity(e.Tenant, e.PayoutID, "payout."+string(e.State)) {
		return app.ErrInvalid
	}
	fp, err := app.Fingerprint(e)
	if err != nil {
		return err
	}
	return s.tx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		cfg := postgres.DefaultConfig()
		cfg.Retention = 365 * 24 * time.Hour
		inbox, err := postgres.New(tx, cfg)
		if err != nil {
			return err
		}
		fresh, err := inbox.Accept(ctx, "payout-projection", e.ID, fp)
		if err != nil || !fresh {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO payout_projection VALUES ($1,$2,$3,$4)
			ON CONFLICT (tenant,payout_id) DO UPDATE SET state=EXCLUDED.state,version=EXCLUDED.version
			WHERE payout_projection.version<EXCLUDED.version`, e.Tenant, e.PayoutID, e.Version, e.State)
		return err
	})
}
