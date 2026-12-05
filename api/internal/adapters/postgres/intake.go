package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/skolldire/go-engine/database/atomic"
	"github.com/skolldire/go-engine/idempotency"
	idempotencypostgres "github.com/skolldire/go-engine/idempotency/postgres"
	"github.com/skolldire/go-engine/outbox"
	outboxpostgres "github.com/skolldire/go-engine/outbox/postgres"
	"github.com/skolldire/payout-router/api/internal/app"
	"github.com/skolldire/payout-router/api/internal/domain/ledger"
	"github.com/skolldire/payout-router/api/internal/domain/payout"
)

type Store struct{ pool *atomic.Pool }

func New(pool *atomic.Pool) *Store { return &Store{pool: pool} }

func idemStore(tx *sql.Tx) (*idempotencypostgres.Store, error) {
	cfg := idempotencypostgres.DefaultConfig()
	cfg.Retention = 365 * 24 * time.Hour
	cfg.MaxResponseBytes = 64 << 10
	return idempotencypostgres.New(tx, cfg)
}

func newID() string {
	var b [16]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (s *Store) Accept(ctx context.Context, a app.Acceptance) (app.Receipt, error) {
	return s.accept(ctx, a, "")
}

func (s *Store) accept(ctx context.Context, a app.Acceptance, topic string) (app.Receipt, error) {
	if err := a.Validate(); err != nil {
		return app.Receipt{}, err
	}
	operation := "payout"
	if a.Batch {
		operation = "batch"
	}
	fingerprint, err := app.Fingerprint(a.Orders)
	if err != nil {
		return app.Receipt{}, err
	}
	request := idempotency.Request{Scope: a.Tenant + "/" + operation, Key: a.Key, Fingerprint: fingerprint}
	var body []byte
	err = s.tx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		idem, err := idemStore(tx)
		if err != nil {
			return err
		}
		claim, err := idem.Claim(ctx, request)
		if err != nil {
			return err
		}
		if !claim.Acquired {
			body = claim.Record.Response
			return nil
		}
		if a.Batch {
			body, err = s.insertBatch(ctx, tx, idem, a, topic)
		} else {
			body, err = s.insertPayout(ctx, tx, a.Tenant, "", a.Orders[0], topic)
		}
		if err != nil {
			return err
		}
		return idem.Complete(ctx, claim.Token, body)
	})
	if errors.Is(err, atomic.ErrCommitOutcomeUnknown) {
		recovery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		lookupErr := s.pool.Tx(recovery, &sql.TxOptions{ReadOnly: true}, func(ctx context.Context, tx *sql.Tx) error {
			store, err := idemStore(tx)
			if err != nil {
				return err
			}
			record, err := store.Lookup(ctx, request)
			if err != nil {
				return err
			}
			if record.State != idempotency.StateCompleted {
				return idempotency.ErrUncertain
			}
			body = record.Response
			return nil
		})
		if lookupErr == nil {
			err = nil
		} else {
			err = errors.Join(app.ErrAcceptanceUncertain, err, lookupErr)
		}
	}
	if errors.Is(err, idempotency.ErrConflict) {
		err = app.ErrConflict
	}
	if err != nil {
		return app.Receipt{}, err
	}
	return app.Receipt{Status: 202, Body: body}, nil
}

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

func (s *Store) insertBatch(ctx context.Context, tx *sql.Tx, idem *idempotencypostgres.Store, a app.Acceptance, topic string) ([]byte, error) {
	batch := payout.PayoutBatch{ID: newID(), Total: len(a.Orders)}
	orders := slices.Clone(a.Orders)
	slices.SortFunc(orders, func(a, b app.Order) int { return strings.Compare(a.Key, b.Key) })
	tokens := make([]string, len(orders))
	currencies := map[string]bool{}
	for i, order := range orders {
		key := order.Key
		order.Key = ""
		fp, err := app.Fingerprint([]app.Order{order})
		if err != nil {
			return nil, err
		}
		claim, err := idem.Claim(ctx, idempotency.Request{Scope: a.Tenant + "/payout", Key: key, Fingerprint: fp})
		if err != nil {
			return nil, err
		}
		if !claim.Acquired {
			return nil, app.ErrConflict
		}
		tokens[i] = claim.Token
		currencies[order.Currency] = true
	}
	// Own all idempotency keys before taking the balance locks.
	for _, currency := range slices.Sorted(maps.Keys(currencies)) {
		var available int64
		err := tx.QueryRowContext(ctx, `SELECT available FROM balances WHERE tenant=$1 AND currency=$2 FOR NO KEY UPDATE`, a.Tenant, currency).Scan(&available)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, app.ErrFunds
		}
		if err != nil {
			return nil, err
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO payout_batches (tenant,id,total) VALUES ($1,$2,$3)`, a.Tenant, batch.ID, batch.Total); err != nil {
		return nil, err
	}
	for i, order := range orders {
		body, err := s.insertPayout(ctx, tx, a.Tenant, batch.ID, order, topic)
		if err != nil {
			return nil, err
		}
		if err := idem.Complete(ctx, tokens[i], body); err != nil {
			return nil, err
		}
	}
	return json.Marshal(batch)
}

func (s *Store) insertPayout(ctx context.Context, tx *sql.Tx, tenant, batch string, order app.Order, topic string) ([]byte, error) {
	p := payout.Payout{Tenant: tenant, ID: newID(), BatchID: batch, Money: order.Money, Recipient: order.Recipient, Reference: order.Reference, State: payout.Queued}
	res, err := tx.ExecContext(ctx, `INSERT INTO payouts (tenant,id,batch_id,currency,amount,recipient,reference)
		SELECT $1,$2,NULLIF($3,''),$4,$5,$6,$7 FROM balances WHERE tenant=$1 AND currency=$4`,
		tenant, p.ID, batch, p.Currency, p.Amount, p.Recipient, p.Reference)
	if err := affected(res, err, app.ErrFunds); err != nil {
		return nil, err
	}
	res, err = tx.ExecContext(ctx, `UPDATE balances SET available=available-$3 WHERE tenant=$1 AND currency=$2 AND available >= $3`, tenant, p.Currency, p.Amount)
	if err := affected(res, err, app.ErrFunds); err != nil {
		return nil, err
	}
	if err := writeMovement(ctx, tx, p, ledger.Reserve); err != nil {
		return nil, err
	}
	if topic != "" {
		if err := appendEvent(ctx, tx, p, topic, 0); err != nil {
			return nil, err
		}
	}
	return json.Marshal(p)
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
