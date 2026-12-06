package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestConnect_PoolCreationFailureIsNotConnected(t *testing.T) {
	saved := newPoolFn
	defer func() { newPoolFn = saved }()
	boom := errors.New("pool broke")
	newPoolFn = func(context.Context, *pgxpool.Config) (*pgxpool.Pool, error) { return nil, boom }
	c := &LocalController{log: slogDiscard(), connURI: "postgres://h:5432/db"}
	pool, err := c.connect(context.Background())
	if pool != nil || !errors.Is(err, ErrNotConnected) {
		t.Errorf("connect = %v, %v; want no pool and ErrNotConnected", pool, err)
	}
	if c.pool != nil {
		t.Error("a failed pool was kept")
	}
}
