package ormtest

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
)

type FailedRewriteCleanupDB struct{ Fail bool }

func (db *FailedRewriteCleanupDB) Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error) {
	if db.Fail {
		return pgconn.CommandTag{}, errors.New("temporary cleanup failed")
	}
	return pgconn.CommandTag{}, nil
}
