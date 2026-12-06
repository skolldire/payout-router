package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	poolatomic "github.com/skolldire/go-engine/database/atomic"
	"github.com/skolldire/payout-router/dispatcher/internal/app"
)

type commitLossConnector struct {
	driver.Connector
	lose  atomic.Bool
	abort atomic.Bool
}

func (c *commitLossConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &commitLossConn{Conn: conn, lose: &c.lose, abort: &c.abort}, nil
}

type commitLossConn struct {
	driver.Conn
	lose  *atomic.Bool
	abort *atomic.Bool
}

func (c *commitLossConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &commitLossTx{Tx: tx, lose: c.lose, abort: c.abort}, nil
}

type commitLossTx struct {
	driver.Tx
	lose  *atomic.Bool
	abort *atomic.Bool
}

func (x *commitLossTx) Commit() error {
	if x.abort.CompareAndSwap(true, false) {
		return errors.Join(driver.ErrBadConn, x.Tx.Rollback())
	}
	err := x.Tx.Commit()
	if err == nil && x.lose.CompareAndSwap(true, false) {
		return driver.ErrBadConn
	}
	return err
}

func commitLossStore(t *testing.T, db *sql.DB) (*Store, *commitLossConnector) {
	t.Helper()
	var schema string
	if err := db.QueryRow(`SELECT current_schema()`).Scan(&schema); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgx.ParseConfig(os.Getenv("PAYOUT_TEST_DATABASE"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["search_path"] = schema
	connector := &commitLossConnector{Connector: stdlib.GetConnector(*cfg)}
	connector.lose.Store(true)
	faultyDB := sql.OpenDB(connector)
	t.Cleanup(func() { _ = faultyDB.Close() })
	p, err := poolatomic.Borrow(faultyDB)
	if err != nil {
		t.Fatal(err)
	}
	return New(p), connector
}

func TestAuthorizationRejectsLeaseExpiredWhileWaiting(t *testing.T) {
	s, db := integrationStore(t)
	p := seedWork(t, db)
	c := claimOne(t, s)
	// Hold a row lock without changing the payout version.
	lock, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err := db.Exec(`UPDATE payouts SET lease_until=clock_timestamp()+interval '1 second' WHERE id=$1`, p); err != nil {
		t.Fatal(err)
	}
	if _, err := lock.Exec(`SELECT 1 FROM payouts WHERE id=$1 FOR UPDATE`, p); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := s.AuthorizeAttempt(t.Context(), c, app.SubmitCommand{Payout: c.Payout, Provider: "psp-a", Key: app.Identity("demo", p, "psp-a")})
		result <- err
	}()
	var blocker int
	if err := lock.QueryRow(`SELECT pg_backend_pid()`).Scan(&blocker); err != nil {
		t.Fatal(err)
	}
	var blocked bool
	for i := 0; i < 75 && !blocked; i++ {
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid<>pg_backend_pid()
			AND wait_event_type='Lock' AND $1=ANY(pg_blocking_pids(pid)))`, blocker).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if !blocked {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !blocked {
		t.Fatal("authorization did not wait on the row lock")
	}
	time.Sleep(time.Second)
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, app.ErrStale) {
		t.Fatalf("expired authorization: %v", err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM attempts`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("attempts=%d: %v", count, err)
	}
}
func seedWork(t *testing.T, db *sql.DB) string {
	t.Helper()
	const id = "existing"
	if _, err := db.Exec(`UPDATE balances SET available=80 WHERE tenant='demo' AND currency='USD';
 INSERT INTO payouts(tenant,id,currency,amount,recipient,reference) VALUES ('demo','existing','USD',20,'simulated','ref');
 INSERT INTO ledger_movements(tenant,payout_id,currency,kind) VALUES ('demo','existing','USD','reserve');
 INSERT INTO ledger_entries VALUES ('demo','existing','reserve','USD','available',-20),('demo','existing','reserve','USD','in_transit',20);`); err != nil {
		t.Fatal(err)
	}
	return id
}

func claimOne(t *testing.T, s *Store) app.Claim {
	t.Helper()
	claims, err := s.Claim(t.Context(), 1, time.Minute)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claim: %+v %v", claims, err)
	}
	return claims[0]
}
func TestLostAuthorizationCommitLeavesRecoverableAttempt(t *testing.T) {
	s, db := integrationStore(t)
	id := seedWork(t, db)
	c := claimOne(t, s)
	faulty, fault := commitLossStore(t, db)
	if !fault.lose.Load() {
		t.Fatal("fault is not armed")
	}
	_, err := faulty.AuthorizeAttempt(t.Context(), c, app.SubmitCommand{Payout: c.Payout, Provider: "psp-a", Key: app.Identity("demo", id, "psp-a")})
	if !errors.Is(err, poolatomic.ErrCommitOutcomeUnknown) {
		t.Fatalf("authorization: %v", err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM attempts WHERE state='possibly_sent'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("attempt count %d: %v", count, err)
	}
	if _, err := db.Exec(`UPDATE payouts SET lease_until=clock_timestamp()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	claims, err := s.Claim(t.Context(), 1, time.Minute)
	if err != nil || len(claims) != 0 {
		t.Fatalf("dispatcher reclaimed an uncertain attempt: %+v %v", claims, err)
	}
}

func TestLostResultCommitSettlesOnce(t *testing.T) {
	s, db := integrationStore(t)
	id := seedWork(t, db)
	c := claimOne(t, s)
	a, err := s.AuthorizeAttempt(t.Context(), c, app.SubmitCommand{
		Payout: c.Payout, Provider: "psp-a", Key: app.Identity("demo", id, "psp-a"),
	})
	if err != nil {
		t.Fatal(err)
	}
	faulty, _ := commitLossStore(t, db)
	result := app.Evidence{Outcome: app.Succeeded}
	if err := faulty.RecordEvidence(t.Context(), c, a, result); !errors.Is(err, poolatomic.ErrCommitOutcomeUnknown) {
		t.Fatalf("result commit: %v", err)
	}
	if err := s.RecordEvidence(t.Context(), c, a, result); !errors.Is(err, app.ErrStale) {
		t.Fatalf("duplicate result: %v", err)
	}
	var resolutions, events int
	err = db.QueryRow(`SELECT (SELECT count(*) FROM ledger_movements WHERE phase='resolution'),(SELECT count(*) FROM outbox)`).Scan(&resolutions, &events)
	if err != nil || resolutions != 1 || events != 1 {
		t.Fatalf("resolutions=%d events=%d: %v", resolutions, events, err)
	}
}
