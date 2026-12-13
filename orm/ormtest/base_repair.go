package ormtest

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type RepairDBStub struct {
	ExecErr error
	ExecSQL []string
}

func (s *RepairDBStub) Exec(_ context.Context, sql string, _ ...interface{}) (pgconn.CommandTag, error) {
	s.ExecSQL = append(s.ExecSQL, sql)
	return pgconn.CommandTag{}, s.ExecErr
}

func (s *RepairDBStub) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	panic("unexpected Query call")
}

func (s *RepairDBStub) QueryRow(_ context.Context, sql string, _ ...interface{}) pgx.Row {
	if row, ok := MetadataTestQueryRow(sql); ok {
		return row
	}
	panic("unexpected QueryRow call")
}

func (s *RepairDBStub) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}
