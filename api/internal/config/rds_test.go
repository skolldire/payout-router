package config

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/skolldire/go-engine/aws/core"
)

func TestRealRDSIAMPool(t *testing.T) {
	path := os.Getenv("PAYOUT_TEST_REAL_RDS_CONFIG")
	if path == "" {
		t.Skip("set PAYOUT_TEST_REAL_RDS_CONFIG to opt in to a provisioned AWS RDS instance")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cfg, err := Load(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.RDSIAM {
		t.Fatal("profile must enable RDS IAM")
	}
	if err := cfg.Validate("api"); err != nil {
		t.Fatal(err)
	}
	session, err := core.Load(ctx, cfg.AWS)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := cfg.OpenDB(ctx, "api", session)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db := pool.DB()
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(2)
	first, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	pid := func(conn *sql.Conn) int {
		t.Helper()
		var value int
		if err := conn.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	a, b := pid(first), pid(second)
	if a == b {
		t.Fatal("expected two physical connections")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	reused, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer reused.Close()
	c := pid(reused)
	if c != a && c != b {
		t.Fatal("expected an existing backend")
	}
	db.SetMaxIdleConns(0)
	if err := reused.Close(); err != nil {
		t.Fatal(err)
	}
	replacement, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	c = pid(replacement)
	if c == a || c == b {
		t.Fatal("expected a fresh backend")
	}
}
