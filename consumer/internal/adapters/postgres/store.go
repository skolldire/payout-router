package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/skolldire/go-engine/database/atomic"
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
