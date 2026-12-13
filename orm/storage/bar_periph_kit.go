package storage

import (
	"context"

	"github.com/banbox/banbot/orm"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type BarExecRecorder struct {
	DBTX
	Execs []string
}

func (d *BarExecRecorder) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	return orm.NewInterfaceRows([][]any{{"sid", "INT", false, false}, {"ts", "TIMESTAMP", false, true}}), nil
}

func (d *BarExecRecorder) Exec(_ context.Context, sql string, _ ...interface{}) (pgconn.CommandTag, error) {
	d.Execs = append(d.Execs, sql)
	return pgconn.CommandTag{}, nil
}

type BarSchemaDB struct {
	DBTX
	Rows func(args []any) [][]any
}

func (d *BarSchemaDB) Query(_ context.Context, _ string, args ...interface{}) (pgx.Rows, error) {
	return orm.NewInterfaceRows(d.Rows(args)), nil
}
