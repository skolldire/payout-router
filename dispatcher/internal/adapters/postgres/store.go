package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/skolldire/go-engine/database/atomic"
	"github.com/skolldire/go-engine/outbox"
	outboxpostgres "github.com/skolldire/go-engine/outbox/postgres"
	"github.com/skolldire/payout-router/dispatcher/internal/app"
	"github.com/skolldire/payout-router/dispatcher/internal/domain/ledger"
	"github.com/skolldire/payout-router/dispatcher/internal/domain/payout"
)

type Store struct{ pool *atomic.Pool }

func New(pool *atomic.Pool) *Store { return &Store{pool: pool} }

func (s *Store) tx(ctx context.Context, run func(context.Context, *sql.Tx) error) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for attempt := 0; ; attempt++ {
		err := s.pool.Tx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted}, run)
		var sqlErr interface{ SQLState() string }
		if attempt == 2 || !errors.As(err, &sqlErr) ||
			(sqlErr.SQLState() != "40001" && sqlErr.SQLState() != "40P01") {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, context.Cause(ctx))
		case <-time.After(time.Duration(attempt+1) * 10 * time.Millisecond):
		}
	}
}

const payoutFields = "p.tenant,p.id,COALESCE(p.batch_id,''),p.currency,p.amount,p.recipient,p.reference,p.state"

func payoutScan(p *payout.Payout) []any {
	return []any{&p.Tenant, &p.ID, &p.BatchID, &p.Currency, &p.Amount, &p.Recipient, &p.Reference, &p.State}
}

func (s *Store) Claim(ctx context.Context, limit int, lease time.Duration) ([]app.Claim, error) {
	var claims []app.Claim
	err := s.tx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		claims = nil
		rows, err := tx.QueryContext(ctx, `
			WITH selected AS (
				SELECT p.tenant,p.id FROM payouts p
				WHERE p.available_at<=clock_timestamp()
				  AND (p.lease_until IS NULL OR p.lease_until<=clock_timestamp())
				  AND p.state IN ('queued','dispatching')
				  AND NOT EXISTS (SELECT 1 FROM attempts a
				        WHERE a.tenant=p.tenant AND a.payout_id=p.id AND a.state IN ('possibly_sent','pending','unknown'))
				ORDER BY p.available_at,p.tenant,p.id LIMIT $1 FOR UPDATE OF p SKIP LOCKED
			)
			UPDATE payouts p SET version=p.version+1,lease_until=clock_timestamp()+$2*interval '1 microsecond',
				state='dispatching'
			FROM selected WHERE p.tenant=selected.tenant AND p.id=selected.id
			RETURNING `+payoutFields+`,p.version, to_json(ARRAY(SELECT DISTINCT a.provider FROM attempts a
                WHERE a.tenant=p.tenant AND a.payout_id=p.id AND a.evidence='confirmed_absent'))`, limit, lease.Microseconds())
		if err != nil {
			return err
		}
		for rows.Next() {
			var claim app.Claim
			var raw []byte
			if err := rows.Scan(append(payoutScan(&claim.Payout), &claim.Version, &raw)...); err != nil {
				rows.Close()
				return err
			}
			if err := json.Unmarshal(raw, &claim.ExcludedProviders); err != nil {
				rows.Close()
				return err
			}
			claims = append(claims, claim)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claims, nil
}
func lockClaim(ctx context.Context, tx *sql.Tx, c app.Claim) error {
	var one int
	err := tx.QueryRowContext(ctx, `WITH locked AS MATERIALIZED (
		SELECT p.lease_until,p.state FROM payouts p WHERE tenant=$1 AND id=$2 AND version=$3
		AND currency=$4 AND amount=$5 AND recipient=$6 AND reference=$7 FOR UPDATE
	) SELECT 1 FROM locked WHERE lease_until>clock_timestamp() AND state IN ('dispatching','unknown','pending')`,
		c.Payout.Tenant, c.Payout.ID, c.Version, c.Payout.Currency, c.Payout.Amount, c.Payout.Recipient, c.Payout.Reference).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return app.ErrStale
	}
	return err
}
func (s *Store) RecordEvidence(ctx context.Context, c app.Claim, a payout.Attempt, e app.Evidence) error {
	p := c.Payout
	if e.Outcome == app.Absent {
		return app.ErrStale
	}
	next := payout.Unknown
	attempt := payout.AttemptUnknown
	var movement ledger.Kind
	switch e.Outcome {
	case app.Retryable:
		next, attempt = payout.Dispatching, payout.NotExecuted
	case app.Pending:
		next, attempt = payout.Pending, payout.AttemptPending
	case app.Succeeded:
		next, attempt, movement = payout.Succeeded, payout.AttemptSucceeded, ledger.Settle
	case app.Rejected:
		next, attempt, movement = payout.Failed, payout.Rejected, ledger.Reverse
	}
	return s.tx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := lockClaim(ctx, tx, c); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `UPDATE attempts SET state=$5,evidence=$6 WHERE tenant=$1 AND payout_id=$2
			AND id=$3 AND provider=$4 AND state IN ('possibly_sent','pending','unknown')`, p.Tenant, p.ID, a.ID, a.Provider, attempt, e.Outcome)
		if err := affected(res, err, app.ErrStale); err != nil {
			return err
		}
		if movement != "" {
			if err := resolve(ctx, tx, p, movement); err != nil {
				return err
			}
		}
		// Reconciliation keeps its claim for a subsequent reschedule. A dispatch
		// handing off uncertainty releases immediately.
		keep := next == payout.Dispatching
		if _, err := tx.ExecContext(ctx, `UPDATE payouts SET state=$3,lease_until=CASE WHEN $4 THEN lease_until END
			WHERE tenant=$1 AND id=$2`, p.Tenant, p.ID, next, keep); err != nil {
			return err
		}
		return stateEvent(ctx, tx, p, next, c.Version)
	})
}
func stateEvent(ctx context.Context, tx *sql.Tx, p payout.Payout, state payout.State, version int64) error {
	switch state {
	case payout.Succeeded, payout.Failed, payout.Unknown:
		if p.State == state {
			return nil
		}
		p.State = state
		return appendEvent(ctx, tx, p, "payout."+string(state), version)
	default:
		return nil
	}
}
func resolve(ctx context.Context, tx *sql.Tx, p payout.Payout, kind ledger.Kind) error {
	if err := writeMovement(ctx, tx, p, kind); err != nil {
		return err
	}
	if kind == ledger.Reverse {
		_, err := tx.ExecContext(ctx, `UPDATE balances SET available=available+$3 WHERE tenant=$1 AND currency=$2`, p.Tenant, p.Currency, p.Amount)
		return err
	}
	return nil
}
func (s *Store) Schedule(ctx context.Context, c app.Claim, at time.Time) error {
	return s.tx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := lockClaim(ctx, tx, c); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `UPDATE payouts SET available_at=$3,lease_until=NULL,
			state=CASE WHEN state='dispatching' AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.tenant=payouts.tenant
				AND a.payout_id=payouts.id AND a.state IN ('possibly_sent','pending','unknown')) THEN 'queued' ELSE state END
			WHERE tenant=$1 AND id=$2`, c.Payout.Tenant, c.Payout.ID, at)
		return err
	})
}
func (s *Store) AuthorizeAttempt(ctx context.Context, c app.Claim, cmd app.SubmitCommand) (payout.Attempt, error) {
	p := c.Payout
	if cmd.Payout != p || cmd.Key != app.Identity(p.Tenant, p.ID, string(cmd.Provider)) {
		return payout.Attempt{}, app.ErrStale
	}
	attempt := payout.Attempt{Provider: cmd.Provider, Key: cmd.Key, State: payout.PossiblySent}
	fp, err := app.Fingerprint([]any{p.Money, p.Recipient, p.Reference})
	if err != nil {
		return attempt, err
	}
	err = s.tx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := lockClaim(ctx, tx, c); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO provider_requests VALUES ($1,$2,$3,$4,$5) ON CONFLICT (tenant,payout_id,provider) DO NOTHING`, p.Tenant, p.ID, cmd.Provider, cmd.Key, fp); err != nil {
			return err
		}
		err := tx.QueryRowContext(ctx, `INSERT INTO attempts (tenant,payout_id,provider,state)
			SELECT tenant,payout_id,provider,'possibly_sent' FROM provider_requests WHERE tenant=$1 AND payout_id=$2
			AND provider=$3 AND provider_key=$4 AND fingerprint=$5
			AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.tenant=$1 AND a.payout_id=$2 AND a.provider=$3 AND a.evidence='confirmed_absent')
			RETURNING id`, p.Tenant, p.ID, cmd.Provider, cmd.Key, fp).Scan(&attempt.ID)
		if errors.Is(err, sql.ErrNoRows) {
			return app.ErrConflict
		}
		return err
	})
	return attempt, err
}
func (s *Store) RecordLocal(ctx context.Context, c app.Claim, provider payout.Provider) error {
	return s.tx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := lockClaim(ctx, tx, c); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO local_rejections VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, c.Payout.Tenant, c.Payout.ID, c.Version, provider)
		return err
	})
}
func (s *Store) Exhaust(ctx context.Context, c app.Claim) error {
	return s.tx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := lockClaim(ctx, tx, c); err != nil {
			return err
		}
		p := c.Payout
		var unsafe bool
		err := tx.QueryRowContext(ctx, `SELECT NOT EXISTS (SELECT 1 FROM attempts WHERE tenant=$1 AND payout_id=$2)
			OR EXISTS (SELECT 1 FROM attempts WHERE tenant=$1 AND payout_id=$2 AND state<>'not_executed')
			OR EXISTS (SELECT 1 FROM local_rejections WHERE tenant=$1 AND payout_id=$2 AND version=$3)`, p.Tenant, p.ID, c.Version).Scan(&unsafe)
		if err != nil {
			return err
		}
		if unsafe {
			return app.ErrNotFound
		}
		if err := resolve(ctx, tx, p, ledger.Reverse); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE payouts SET state='failed',lease_until=NULL WHERE tenant=$1 AND id=$2`, p.Tenant, p.ID); err != nil {
			return err
		}
		return stateEvent(ctx, tx, p, payout.Failed, c.Version)
	})
}
func writeMovement(ctx context.Context, tx *sql.Tx, p payout.Payout, kind ledger.Kind) error {
	entries, err := ledger.Movement(kind, p.Amount)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO ledger_movements (tenant,payout_id,currency,kind) VALUES ($1,$2,$3,$4)`, p.Tenant, p.ID, p.Currency, kind)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO ledger_entries (tenant,payout_id,currency,kind,account,amount)
		VALUES ($1,$2,$3,$4,$5,$6),($1,$2,$3,$4,$7,$8)`, p.Tenant, p.ID, p.Currency, kind, entries[0].Account, entries[0].Amount, entries[1].Account, entries[1].Amount)
	return err
}
func appendEvent(ctx context.Context, tx *sql.Tx, p payout.Payout, topic string, version int64) error {
	cfg := outboxpostgres.DefaultConfig()
	cfg.MaxEventBytes = 8192
	writer, err := outboxpostgres.NewWriter(tx, cfg)
	if err != nil {
		return err
	}
	e := app.Event{ID: app.Identity(p.Tenant, p.ID, topic), Tenant: p.Tenant, PayoutID: p.ID, State: p.State, Version: version}
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM outbox WHERE event_id=$1)`, []byte(e.ID)).Scan(&exists); err != nil || exists {
		return err
	}
	return outbox.AppendJSON(ctx, writer, outbox.Event{ID: e.ID, Topic: topic, Key: app.Identity(p.Tenant, p.ID), Sequence: uint64(version)}, e)
}
func affected(result sql.Result, err, missing error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return missing
	}
	return err
}
