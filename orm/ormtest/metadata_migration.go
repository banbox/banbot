package ormtest

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// questLatestMigration is the last version section of sql/qdb_migrations.sql the metadata tests replay
// (8: the bar table families, whose Go hook finds no kline table in this double; 9: adjustment factors and
// corporate actions).
const QuestLatestMigration = int64(9)

type MetadataMigrationDB struct {
	BarColumn, Exists, FailMarker bool
	AddCount                      int
	Versions                      []int64
	DdlErr                        error
}

// The version 8 hook probes for the former kline tables: this database has none.
func (db *MetadataMigrationDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unexpected Query")
}

func (db *MetadataMigrationDB) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	switch {
	case strings.HasPrefix(sql, "SELECT count(*) FROM tables() WHERE table_name"), strings.HasPrefix(sql, "SELECT count(*) FROM sranges_q"):
		return FakeRow{Vals: []any{int64(0)}}
	case strings.HasPrefix(sql, "SELECT table_row_count"):
		return FakeRow{Vals: []any{int64(0), int64(0), int64(1), int64(1), false}}
	}
	return FakeRow{Err: errors.New("unexpected QueryRow: " + sql)}
}

func (db *MetadataMigrationDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if strings.HasPrefix(sql, "CREATE TABLE IF NOT EXISTS kline_un_q") && !db.Exists {
		db.Exists = true
		db.BarColumn = strings.Contains(sql, "bar_ts")
	}
	if strings.HasPrefix(sql, "ALTER TABLE kline_un_q ADD COLUMN bar_ts") {
		db.AddCount++
		if db.DdlErr != nil {
			return pgconn.CommandTag{}, db.DdlErr
		}
		if db.BarColumn {
			return pgconn.CommandTag{}, errors.New("column 'bar_ts' already exists")
		}
		db.BarColumn = true
	}
	if strings.HasPrefix(sql, "insert into schema_migrations") {
		if db.FailMarker {
			db.FailMarker = false
			return pgconn.CommandTag{}, errors.New("interrupted before migration marker")
		}
		db.Versions = append(db.Versions, args[0].(int64))
	}
	return pgconn.CommandTag{}, nil
}
