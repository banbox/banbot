package ormtest

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// memQuestBarDB is an in-memory QuestDB double for the bar table migration (version 8). Tables hold per-sid row
// counts. WAL lag is modelled per table: while lag[table] > 0 every WAL probe reports pending transactions and
// every read of the table shows it empty (a reader ahead of the apply job), each probe consuming one step.
type MemQuestBarDB struct {
	Tables   map[string]map[int32]int64
	Sranges  map[string]int64 // rows per tbl value
	Lag      map[string]int
	DropLag  map[string]int // probes during which a dropped table is still listed
	dropped  map[string]bool
	Versions []int64
	Execs    []string
	ExecErr  func(sql string) error
}

func NewMemQuestBarDB() *MemQuestBarDB {
	return &MemQuestBarDB{Tables: map[string]map[int32]int64{}, Sranges: map[string]int64{}, Lag: map[string]int{},
		DropLag: map[string]int{}, dropped: map[string]bool{}}
}

func unquoteIdent(name string) string { return strings.Trim(name, `"`) }

func (db *MemQuestBarDB) exists(table string) bool {
	if db.dropped[table] {
		if db.DropLag[table] > 0 {
			db.DropLag[table]--
			return true
		}
		delete(db.dropped, table)
	}
	_, ok := db.Tables[table]
	return ok
}

func (db *MemQuestBarDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	db.Execs = append(db.Execs, sql)
	if db.ExecErr != nil {
		if err := db.ExecErr(sql); err != nil {
			return pgconn.CommandTag{}, err
		}
	}
	switch {
	case strings.HasPrefix(sql, "RENAME TABLE "):
		parts := strings.Fields(sql)
		from, to := unquoteIdent(parts[2]), unquoteIdent(parts[4])
		rows, ok := db.Tables[from]
		if !ok {
			return pgconn.CommandTag{}, fmt.Errorf("table does not exist [table=%s]", from)
		}
		if _, taken := db.Tables[to]; taken {
			return pgconn.CommandTag{}, fmt.Errorf("table already exists [table=%s]", to)
		}
		delete(db.Tables, from)
		db.Tables[to] = rows
		db.Lag[to] = db.Lag[from]
		delete(db.Lag, from)
	case strings.HasPrefix(sql, "DROP TABLE "):
		name := unquoteIdent(strings.Fields(sql)[len(strings.Fields(sql))-1])
		if len(db.Tables[name]) > 0 {
			panic("migration dropped a table that holds rows: " + name)
		}
		delete(db.Tables, name)
		db.dropped[name] = true
	case strings.HasPrefix(sql, "UPDATE sranges_q SET tbl"):
		target, source := args[0].(string), args[1].(string)
		if n := db.Sranges[source]; n > 0 {
			db.Sranges[target] += n
			delete(db.Sranges, source)
		}
	case strings.HasPrefix(sql, "create table if not exists "):
		name, _, _ := strings.Cut(strings.TrimPrefix(sql, "create table if not exists "), " ")
		if _, ok := db.Tables[name]; !ok {
			db.Tables[name] = map[int32]int64{}
		}
	case strings.HasPrefix(sql, "insert into schema_migrations"):
		db.Versions = append(db.Versions, args[0].(int64))
	}
	return pgconn.CommandTag{}, nil
}

func (db *MemQuestBarDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	switch {
	case strings.HasPrefix(sql, "SELECT count(*) FROM tables() WHERE table_name"):
		if db.exists(args[0].(string)) {
			return FakeRow{Vals: []any{int64(1)}}
		}
		return FakeRow{Vals: []any{int64(0)}}
	case strings.HasPrefix(sql, "SELECT table_row_count, wal_pending_row_count, wal_txn, table_txn, table_suspended"):
		table := args[0].(string)
		if _, ok := db.Tables[table]; !ok && table != "sranges_q" {
			return FakeRow{Err: pgx.ErrNoRows}
		}
		var total int64
		for _, n := range db.Tables[table] {
			total += n
		}
		if db.Lag[table] > 0 {
			db.Lag[table]--
			return FakeRow{Vals: []any{int64(0), total, int64(7), int64(6), false}}
		}
		return FakeRow{Vals: []any{total, int64(0), int64(7), int64(7), false}}
	case strings.HasPrefix(sql, "SELECT count(*) FROM sranges_q WHERE tbl"):
		return FakeRow{Vals: []any{db.Sranges[args[0].(string)]}}
	}
	return FakeRow{Err: fmt.Errorf("unexpected QueryRow: %s", sql)}
}

func (db *MemQuestBarDB) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	if !strings.HasPrefix(sql, `SELECT "sid", count(*) FROM `) {
		return nil, fmt.Errorf("unexpected Query: %s", sql)
	}
	table := unquoteIdent(strings.Fields(sql)[4])
	rows, ok := db.Tables[table]
	if !ok {
		return nil, fmt.Errorf("table does not exist [table=%s]", table)
	}
	if db.Lag[table] > 0 { // rows not applied yet are invisible
		db.Lag[table]--
		return NewFakeRows(nil), nil
	}
	sids := make([]int32, 0, len(rows))
	for sid := range rows {
		sids = append(sids, sid)
	}
	sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
	out := make([][]any, 0, len(sids))
	for _, sid := range sids {
		out = append(out, []any{sid, rows[sid]})
	}
	return NewFakeRows(out), nil
}

func (db *MemQuestBarDB) Count(prefix string) int {
	n := 0
	for _, sql := range db.Execs {
		if strings.HasPrefix(sql, prefix) {
			n++
		}
	}
	return n
}

// legacyQuestBarDB is a database of the single-family layout: kline tables with rows and coverage rows.
func LegacyQuestBarDB() *MemQuestBarDB {
	db := NewMemQuestBarDB()
	for i, tf := range orm.StoredKlineTimeframes() {
		db.Tables["kline_"+tf] = map[int32]int64{1: int64(100 * (i + 1)), 2: 7}
		db.Sranges["kline_"+tf] = int64(3 + i)
	}
	db.Sranges["oi_1h"] = 5 // coverage of another series is not touched
	return db
}

func AssertQuestBarMigrated(t *testing.T, db *MemQuestBarDB) {
	t.Helper()
	for i, tf := range orm.StoredKlineTimeframes() {
		if _, ok := db.Tables["kline_"+tf]; ok {
			t.Fatalf("kline_%s still exists", tf)
		}
		got := db.Tables["bar_crypto_"+tf]
		if got[1] != int64(100*(i+1)) || got[2] != 7 || len(got) != 2 {
			t.Fatalf("bar_crypto_%s rows = %v", tf, got)
		}
		if db.Sranges["kline_"+tf] != 0 || db.Sranges["bar_crypto_"+tf] != int64(3+i) {
			t.Fatalf("sranges of %s: %v", tf, db.Sranges)
		}
	}
	if db.Sranges["oi_1h"] != 5 {
		t.Fatalf("coverage of another series changed: %v", db.Sranges)
	}
}

const QuestBarMigrationDDL = "-- version 8\n-- bar table families\n"

// stuckSRangesDB keeps the old coverage rows visible while stuck reports true (an UPDATE not applied yet).
type StuckSRangesDB struct {
	*MemQuestBarDB
	Stuck func() bool
}

func (db *StuckSRangesDB) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if strings.HasPrefix(sql, "UPDATE sranges_q SET tbl") && db.Stuck() {
		db.Execs = append(db.Execs, sql)
		return pgconn.CommandTag{}, nil
	}
	return db.MemQuestBarDB.Exec(ctx, sql, args...)
}

// pgBarMigrationDB records the statements of the PostgreSQL hook and answers its catalog probes.
type PgBarMigrationDB struct {
	Tables map[string]bool // table -> holds rows
	Execs  []string
}

func (db *PgBarMigrationDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	db.Execs = append(db.Execs, strings.TrimSpace(sql+" "+strings.Trim(fmt.Sprintf("%v", args), "[]")))
	fields := strings.Fields(sql)
	switch {
	case strings.HasPrefix(sql, "ALTER TABLE") && strings.Contains(sql, "RENAME TO"):
		from, to := unquoteIdent(strings.TrimPrefix(fields[2], "public.")), unquoteIdent(fields[5])
		db.Tables[to] = db.Tables[from]
		delete(db.Tables, from)
	case strings.HasPrefix(sql, "DROP TABLE"):
		name := unquoteIdent(strings.TrimPrefix(fields[2], "public."))
		if db.Tables[name] {
			panic("dropped a table that holds rows: " + name)
		}
		delete(db.Tables, name)
	}
	return pgconn.CommandTag{}, nil
}

func (db *PgBarMigrationDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unexpected Query")
}

func (db *PgBarMigrationDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	switch {
	case strings.HasPrefix(sql, "SELECT to_regclass"):
		_, ok := db.Tables[unquoteIdent(strings.TrimPrefix(args[0].(string), "public."))]
		return FakeRow{Vals: []any{ok}}
	case strings.HasPrefix(sql, "SELECT EXISTS (SELECT 1 FROM public."):
		name := unquoteIdent(strings.TrimSuffix(strings.TrimPrefix(sql, "SELECT EXISTS (SELECT 1 FROM public."), ")"))
		return FakeRow{Vals: []any{db.Tables[name]}}
	}
	return FakeRow{Err: fmt.Errorf("unexpected QueryRow: %s", sql)}
}
