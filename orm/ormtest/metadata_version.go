package ormtest

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
)

// Extra queries establish the metadata allocator's initial WAL/version floor;
// legacy fixtures that focus on another operation start with an empty catalog.
func MetadataTestQueryRow(sql string) (pgx.Row, bool) {
	if strings.HasPrefix(sql, "SELECT coalesce(cast(max(ts) as long), 0) FROM") {
		return ScriptedRow{Values: []any{int64(0)}}, true
	}
	if strings.HasPrefix(sql, "SELECT sequencerTxn, writerTxn, suspended") {
		return ScriptedRow{Values: []any{int64(0), int64(0), false}}, true
	}
	return nil, false
}

type MetadataSeedDB struct {
	VisibilityDBStub
	Read func(string, ...any) pgx.Row
}

func (db *MetadataSeedDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	return db.Read(sql, args...)
}
