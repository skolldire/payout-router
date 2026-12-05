package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/skolldire/payout-router/api/internal/app"
	"github.com/skolldire/payout-router/api/internal/domain/ledger"
	"github.com/skolldire/payout-router/api/internal/domain/payout"
)

const attemptPageSize = 50

func (s *Store) Payout(ctx context.Context, tenant, id string, after int64) (app.PayoutView, error) {
	view := app.PayoutView{Attempts: []payout.Attempt{}, Entries: []ledger.Entry{}}
	err := s.pool.Tx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead}, func(ctx context.Context, tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `SELECT `+payoutFields+` FROM payouts p WHERE tenant=$1 AND id=$2`, tenant, id).Scan(payoutScan(&view.Payout)...)
		if errors.Is(err, sql.ErrNoRows) {
			return app.ErrNotFound
		}
		if err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, `SELECT id,provider,state FROM attempts WHERE tenant=$1 AND payout_id=$2 AND id>$3 ORDER BY id LIMIT $4`, tenant, id, after, attemptPageSize+1)
		if err != nil {
			return err
		}
		for rows.Next() {
			var a payout.Attempt
			if err := rows.Scan(&a.ID, &a.Provider, &a.State); err != nil {
				rows.Close()
				return err
			}
			view.Attempts = append(view.Attempts, a)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(view.Attempts) > attemptPageSize {
			view.Attempts = view.Attempts[:attemptPageSize]
			view.NextAttempt = view.Attempts[attemptPageSize-1].ID
		}
		rows, err = tx.QueryContext(ctx, `SELECT account,amount FROM ledger_entries WHERE tenant=$1 AND payout_id=$2 ORDER BY kind,account`, tenant, id)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var e ledger.Entry
			if err := rows.Scan(&e.Account, &e.Amount); err != nil {
				return err
			}
			view.Entries = append(view.Entries, e)
		}
		return rows.Err()
	})
	return view, err
}

func (s *Store) Batch(ctx context.Context, tenant, id string) (payout.PayoutBatch, error) {
	b := payout.PayoutBatch{ID: id, Progress: map[payout.State]int{}}
	rows, err := s.pool.DB().QueryContext(ctx, `SELECT state,count(*) FROM payouts WHERE tenant=$1 AND batch_id=$2 GROUP BY state ORDER BY state`, tenant, id)
	if err != nil {
		return b, err
	}
	defer rows.Close()
	for rows.Next() {
		var state payout.State
		var count int
		if err := rows.Scan(&state, &count); err != nil {
			return b, err
		}
		b.Total += count
		b.Progress[state] = count
	}
	if err := rows.Err(); err != nil {
		return b, err
	}
	if b.Total == 0 {
		return b, app.ErrNotFound
	}
	return b, nil
}
