package qdbx

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DB is the read side the snapshot and introspection helpers need.
type DB interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Execer is the write side of the swap helpers.
type Execer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

// SwapDB is what a table swap needs: reads for verification and DDL for the renames.
type SwapDB interface {
	DB
	Execer
}

// CompactSpec is the part of a table's compaction metadata that shapes the rewrite SQL.
type CompactSpec struct {
	LatestByKeys string
	SelectCols   string
	PartitionBy  string
	DedupKeys    string
}

func quoteIdent(name string) string {
	return pgx.Identifier{name}.Sanitize()
}
