package ormtest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/orm/qdbx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type ScriptedCompactDB struct {
	mu         sync.Mutex
	Rows       []pgx.Row
	QuerySQL   []string
	ExecSQL    []string
	ExecErrAt  map[int]error
	QueryFn    func(string, ...any) (pgx.Rows, error)
	QueryRowFn func(string, ...any) pgx.Row
}

func (s *ScriptedCompactDB) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	idx := len(s.ExecSQL)
	s.ExecSQL = append(s.ExecSQL, sql)
	return pgconn.CommandTag{}, s.ExecErrAt[idx]
}

func (s *ScriptedCompactDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.QuerySQL = append(s.QuerySQL, sql)
	if s.QueryRowFn != nil {
		return s.QueryRowFn(sql, args...)
	}
	if len(s.Rows) == 0 {
		return ScriptedRow{Err: errors.New("unexpected QueryRow")}
	}
	row := s.Rows[0]
	s.Rows = s.Rows[1:]
	return row
}

func (s *ScriptedCompactDB) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.QuerySQL = append(s.QuerySQL, sql)
	if s.QueryFn != nil {
		return s.QueryFn(sql, args...)
	}
	return nil, errors.New("unexpected Query")
}

func (s *ScriptedCompactDB) QueryCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.QuerySQL)
}

func (s *ScriptedCompactDB) ExecCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.ExecSQL)
}

type ScriptedRow struct {
	Values []any
	Err    error
}

func (r ScriptedRow) Scan(dest ...any) error {
	if r.Err != nil {
		return r.Err
	}
	if len(dest) != len(r.Values) {
		return errors.New("scan destination count mismatch")
	}
	for i, value := range r.Values {
		switch out := dest[i].(type) {
		case *int64:
			*out = value.(int64)
		case **int64:
			if value == nil {
				*out = nil
				continue
			}
			item := value.(int64)
			*out = &item
		case *bool:
			*out = value.(bool)
		default:
			return errors.New("unsupported scan destination")
		}
	}
	return nil
}

func MetricsRow(rowCount, pendingRows, walTxn, tableTxn int64, suspended bool) pgx.Row {
	return ScriptedRow{Values: []any{rowCount, pendingRows, walTxn, tableTxn, suspended}}
}

func CountRow(count int64) pgx.Row {
	return ScriptedRow{Values: []any{count}}
}

type CompactDBStub struct {
	Counts   []int64
	queryErr error
	QueryIdx int
}

func (s *CompactDBStub) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	panic("unexpected Exec call")
}

func (s *CompactDBStub) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unexpected Query")
}

func (s *CompactDBStub) QueryRow(context.Context, string, ...any) pgx.Row {
	if s.queryErr != nil {
		return compactRowStub{err: s.queryErr}
	}
	if len(s.Counts) == 0 {
		return compactRowStub{count: 0}
	}
	idx := s.QueryIdx
	if idx >= len(s.Counts) {
		idx = len(s.Counts) - 1
	}
	s.QueryIdx++
	return compactRowStub{count: s.Counts[idx]}
}

type compactRowStub struct {
	count int64
	err   error
}

func (r compactRowStub) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != 1 {
		return errors.New("expected one scan destination")
	}
	ptr, ok := dest[0].(*int64)
	if !ok {
		return errors.New("expected *int64 scan destination")
	}
	*ptr = r.count
	return nil
}

func CompactRewriteQuery(sql string, _ ...any) (pgx.Rows, error) {
	return CompactRewriteQueryWithRowCount(sql, 1)
}

func CompactRewriteQueryWithRowCount(sql string, rowCount int, _ ...any) (pgx.Rows, error) {
	if strings.Contains(sql, "table_columns") {
		return NewInterfaceRows([][]any{
			{"sid", "INT", false, true},
			{"timeframe", "SYMBOL", false, true},
			{"ts", "TIMESTAMP", true, true},
			{"start_ms", "LONG", false, false},
			{"stop_ms", "LONG", false, false},
			{"is_deleted", "BOOLEAN", false, false},
			{"quality", "DOUBLE", false, false},
		}), nil
	}
	rows := make([][]any, rowCount)
	for i := range rows {
		rows[i] = []any{int32(7), "1m", time.UnixMilli(int64(123 + i)).UTC(), int64(100), int64(200), nil, float64(i) + 1.25}
	}
	return NewInterfaceRows(rows), nil
}

// countingIntentStore is an in-memory intent store that counts its writes, so a test can assert that the
// durable intent exists before the first destructive statement and is gone after a completed swap.
type countingIntentStore struct {
	*qdbx.MemIntentStore
	Saves   int
	Removes int
}

func NewCountingIntentStore() *countingIntentStore {
	return &countingIntentStore{MemIntentStore: qdbx.NewMemIntentStore()}
}

func (s *countingIntentStore) Save(intent *qdbx.Intent) error {
	s.Saves++
	return s.MemIntentStore.Save(intent)
}

func (s *countingIntentStore) Remove(table string) error {
	s.Removes++
	return s.MemIntentStore.Remove(table)
}

type SwapRecoveryDB struct {
	Tables     map[string]bool
	Rows       map[string][][]any
	ExecSQL    []string
	BeforeExec func(string)
}

func (db *SwapRecoveryDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	if strings.Contains(sql, "FROM tables()") {
		if len(args) != 1 {
			return ScriptedRow{Err: errors.New("missing table name")}
		}
		var count int64
		if db.Tables[args[0].(string)] {
			count = 1
		}
		return CountRow(count)
	}
	return ScriptedRow{Err: fmt.Errorf("unexpected QueryRow: %s", sql)}
}

func (db *SwapRecoveryDB) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	if strings.Contains(sql, "table_columns") {
		return NewInterfaceRows([][]any{
			{"sid", "INT", false, true},
			{"ts", "TIMESTAMP", true, true},
			{"is_deleted", "BOOLEAN", false, false},
		}), nil
	}
	for table, exists := range db.Tables {
		if exists && strings.Contains(sql, `FROM "`+table+`"`) {
			return NewInterfaceRows(db.Rows[table]), nil
		}
	}
	return nil, fmt.Errorf("query references no existing table: %s", sql)
}

func (db *SwapRecoveryDB) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	if db.BeforeExec != nil {
		db.BeforeExec(sql)
	}
	db.ExecSQL = append(db.ExecSQL, sql)
	parts := strings.Fields(sql)
	switch {
	case len(parts) == 5 && parts[0] == "RENAME":
		from, to := strings.Trim(parts[2], `"`), strings.Trim(parts[4], `"`)
		if !db.Tables[from] || db.Tables[to] {
			return pgconn.CommandTag{}, fmt.Errorf("invalid rename %s to %s", from, to)
		}
		db.Tables[from] = false
		db.Tables[to] = true
		db.Rows[to] = db.Rows[from]
		delete(db.Rows, from)
	case len(parts) >= 3 && parts[0] == "DROP":
		name := strings.Trim(parts[len(parts)-1], `"`)
		db.Tables[name] = false
		delete(db.Rows, name)
	default:
		return pgconn.CommandTag{}, fmt.Errorf("unexpected Exec: %s", sql)
	}
	return pgconn.CommandTag{}, nil
}
