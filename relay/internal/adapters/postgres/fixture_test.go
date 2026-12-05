package postgres

import (
	"crypto/rand"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/skolldire/go-engine/database/atomic"
)

func integrationStore(t *testing.T) (*atomic.Pool, *sql.DB) {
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
	schema := "payout_test_" + strings.ToLower(rand.Text())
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
	return pool, db
}
