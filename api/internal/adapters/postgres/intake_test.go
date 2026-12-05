package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/skolldire/go-engine/database/atomic"
	"github.com/skolldire/payout-router/api/internal/app"
	"github.com/skolldire/payout-router/api/internal/domain/payout"
)

func integrationStore(t *testing.T) (*Store, *sql.DB) {
	t.Helper()
	dsn := os.Getenv("PAYOUT_TEST_DATABASE")
	if dsn == "" {
		t.Skip("PAYOUT_TEST_DATABASE must point to a disposable PostgreSQL database")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin := stdlib.OpenDB(*cfg)
	schema := "payout_test_" + newID()
	if _, err := admin.Exec("CREATE SCHEMA " + schema); err != nil {
		_ = admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, err := admin.Exec("DROP SCHEMA " + schema + " CASCADE")
		if err != nil {
			t.Error(err)
		}
		_ = admin.Close()
	})
	cfg.RuntimeParams["search_path"] = schema
	db := stdlib.OpenDB(*cfg)
	db.SetMaxOpenConns(48)
	t.Cleanup(func() { _ = db.Close() })
	schemaSQL, err := os.ReadFile(os.Getenv("PAYOUT_TEST_SCHEMA"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(string(schemaSQL)); err != nil {
		t.Fatal(fmt.Errorf("apply schema: %w", err))
	}
	if _, err = db.Exec(`INSERT INTO tenants VALUES ('demo'); INSERT INTO balances VALUES ('demo','USD',100)`); err != nil {
		t.Fatal(err)
	}
	writer := stdlib.OpenDB(*cfg)
	writer.SetMaxOpenConns(48)
	t.Cleanup(func() { _ = writer.Close() })
	pool, err := atomic.Borrow(writer)
	if err != nil {
		t.Fatal(err)
	}
	return New(pool), db
}

func TestAcceptanceRollbackAfterOutbox(t *testing.T) {
	store, db := integrationStore(t)
	ctx := context.Background()
	// The test enables an intake event to exercise the common transaction without
	// expanding the demo's public event contract.
	_, err := db.Exec(`CREATE FUNCTION fail_idempotency_completion() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		IF NOT EXISTS (SELECT 1 FROM outbox) THEN
			RAISE EXCEPTION 'expected outbox row before completion';
		END IF;
		RAISE EXCEPTION 'injected failure after outbox append';
	END $$;
	CREATE TRIGGER fail_completion BEFORE UPDATE ON idempotency_keys FOR EACH ROW
	WHEN (NEW.state='completed') EXECUTE FUNCTION fail_idempotency_completion()`)
	if err != nil {
		t.Fatal(err)
	}
	req := app.Acceptance{Tenant: "demo", Key: "rollback", Orders: []app.Order{{Money: payout.Money{Amount: 40, Currency: "USD"}, Recipient: "fake", Reference: "ref"}}}
	if _, err := store.accept(ctx, req, "test.accepted"); err == nil || !strings.Contains(err.Error(), "injected failure after outbox append") {
		t.Fatalf("got %v", err)
	}
	assertIntakeCounts(t, db, 0, 0, 0, 0, 0, 100)
	if _, err := db.Exec(`DROP TRIGGER fail_completion ON idempotency_keys`); err != nil {
		t.Fatal(err)
	}
	if receipt, err := store.accept(ctx, req, "test.accepted"); err != nil || receipt.Status != 202 {
		t.Fatalf("%+v %v", receipt, err)
	}
	assertIntakeCounts(t, db, 1, 1, 2, 1, 1, 60)
}

func assertIntakeCounts(t *testing.T, db *sql.DB, payouts, movements, entries, events, claims, available int) {
	t.Helper()
	var got [6]int
	err := db.QueryRow(`SELECT (SELECT count(*) FROM payouts),
		(SELECT count(*) FROM ledger_movements), (SELECT count(*) FROM ledger_entries),
		(SELECT count(*) FROM outbox), (SELECT count(*) FROM idempotency_keys),
		(SELECT available FROM balances WHERE tenant='demo' AND currency='USD')`).
		Scan(&got[0], &got[1], &got[2], &got[3], &got[4], &got[5])
	if want := [6]int{payouts, movements, entries, events, claims, available}; err != nil || got != want {
		t.Fatalf("got %v, want %v (%v)", got, want, err)
	}
}
