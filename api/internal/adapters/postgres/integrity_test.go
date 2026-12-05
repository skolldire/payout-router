package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	poolatomic "github.com/skolldire/go-engine/database/atomic"
	"github.com/skolldire/payout-router/api/internal/adapters/httpapi"
	"github.com/skolldire/payout-router/api/internal/app"
	"github.com/skolldire/payout-router/api/internal/domain/payout"
)

func order(amount int64, ref string) app.Order {
	return app.Order{Money: payout.Money{Amount: amount, Currency: "USD"}, Recipient: "simulated", Reference: ref}
}

func accepted(t *testing.T, s *Store, o app.Order) payout.Payout {
	t.Helper()
	r, err := s.Accept(t.Context(), app.Acceptance{Tenant: "demo", Key: o.Reference, Orders: []app.Order{o}})
	if err != nil {
		t.Fatal(err)
	}
	var p payout.Payout
	if err := json.Unmarshal(r.Body, &p); err != nil {
		t.Fatal(err)
	}
	return p
}

func newHTTP(t *testing.T, s *Store, db *sql.DB) *httptest.Server {
	t.Helper()
	handler, err := httpapi.New(s, s, db.PingContext, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

func send(ctx context.Context, client *http.Client, url, tenant, key string, body any) (int, []byte, error) {
	data, err := json.Marshal(body)
	if err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("X-Tenant-ID", tenant)
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	var raw json.RawMessage
	err = json.NewDecoder(resp.Body).Decode(&raw)
	return resp.StatusCode, raw, err
}

func TestConcurrentHTTPReplayAndFunds(t *testing.T) {
	s, db := integrationStore(t)
	server := newHTTP(t, s, db)
	post := func(key string, amount int64) (int, []byte, error) {
		return send(t.Context(), server.Client(), server.URL+"/v1/payouts", "demo", key, order(amount, "http"))
	}
	var wg sync.WaitGroup
	replies := make(chan []byte, 24)
	for range cap(replies) {
		wg.Go(func() {
			status, body, err := post("same", 40)
			if err != nil || status != 202 {
				t.Errorf("accept: %d %s %v", status, body, err)
			}
			replies <- body
		})
	}
	wg.Wait()
	close(replies)
	first := <-replies
	for reply := range replies {
		if !bytes.Equal(first, reply) {
			t.Error("replay body changed")
		}
	}
	if status, _, _ := post("same", 41); status != 409 {
		t.Fatalf("conflict status %d", status)
	}
	assertIntakeCounts(t, db, 1, 1, 2, 0, 1, 60)
	var acceptedCount atomic.Int32
	for i := range 12 {
		wg.Go(func() {
			status, body, err := post(fmt.Sprint(i), 50)
			if err != nil || (status != 202 && status != 422) {
				t.Errorf("funds: %d %s %v", status, body, err)
			}
			if status == 202 {
				acceptedCount.Add(1)
			}
		})
	}
	wg.Wait()
	if acceptedCount.Load() != 1 {
		t.Fatal("expected one additional reservation")
	}
	assertIntakeCounts(t, db, 2, 2, 4, 0, 2, 10)
}

func TestBatchRollsBackOnConflictAndInsufficientFunds(t *testing.T) {
	s, db := integrationStore(t)
	existing := order(10, "existing")
	accepted(t, s, existing)
	for _, test := range []struct {
		want   error
		second app.Order
	}{
		{app.ErrConflict, existing},
		{app.ErrFunds, order(81, "too-expensive")},
	} {
		first := order(20, "first")
		first.Key = "a-first"
		test.second.Key = test.second.Reference
		_, err := s.Accept(t.Context(), app.Acceptance{Tenant: "demo", Key: "batch", Batch: true, Orders: []app.Order{first, test.second}})
		if !errors.Is(err, test.want) {
			t.Fatalf("got %v want %v", err, test.want)
		}
		assertIntakeCounts(t, db, 1, 1, 2, 0, 1, 90)
	}
}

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

func TestAcceptanceRecoversLostCommitResponse(t *testing.T) {
	_, db := integrationStore(t)
	store, connector := commitLossStore(t, db)
	req := app.Acceptance{Tenant: "demo", Key: "lost-commit", Orders: []app.Order{order(40, "lost-commit")}}
	first, err := store.Accept(t.Context(), req)
	if err != nil || first.Status != 202 || connector.lose.Load() {
		t.Fatalf("commit recovery: %+v %v", first, err)
	}
	second, err := store.Accept(t.Context(), req)
	if err != nil || !bytes.Equal(first.Body, second.Body) {
		t.Fatalf("replay: %+v %v", second, err)
	}
	assertIntakeCounts(t, db, 1, 1, 2, 0, 1, 60)
}

func TestDatabaseRejectsUnbalancedMovement(t *testing.T) {
	s, db := integrationStore(t)
	p := accepted(t, s, order(20, "unbalanced"))
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO ledger_movements (tenant,payout_id,currency,kind) VALUES ('demo',$1,'USD','settle')`, p.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO ledger_entries VALUES ('demo',$1,'settle','USD','in_transit',-20),('demo',$1,'settle','USD','paid',19)`, p.ID); err != nil {
		t.Fatal(err)
	}
	var constraint interface{ SQLState() string }
	if err := tx.Commit(); !errors.As(err, &constraint) || constraint.SQLState() != "23514" {
		t.Fatalf("invalid movement commit: %v", err)
	}
	assertIntakeCounts(t, db, 1, 1, 2, 0, 1, 80)
}

func TestUnresolvedAcceptanceAsksForReplayWithSameKey(t *testing.T) {
	_, db := integrationStore(t)
	store, fault := commitLossStore(t, db)
	fault.lose.Store(false)
	fault.abort.Store(true)
	server := newHTTP(t, store, db)
	path := server.URL + "/v1/payouts"
	body := order(40, "unknown-commit")
	status, problem, err := send(t.Context(), server.Client(), path, "demo", "stable-key", body)
	if err != nil || status != 503 || !bytes.Contains(problem, []byte("same Idempotency-Key")) {
		t.Fatalf("%d %s: %v", status, problem, err)
	}
	assertIntakeCounts(t, db, 0, 0, 0, 0, 0, 100)
	status, _, err = send(t.Context(), server.Client(), path, "demo", "stable-key", body)
	if err != nil || status != 202 {
		t.Fatalf("replay %d: %v", status, err)
	}
	assertIntakeCounts(t, db, 1, 1, 2, 0, 1, 60)
}
