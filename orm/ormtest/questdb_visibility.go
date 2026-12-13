package ormtest

import (
	"context"
	"crypto/sha256"
	"reflect"
	"strings"

	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type VisibilityDBStub struct {
	ExecX     func(sql string, args ...interface{}) (pgconn.CommandTag, error)
	QueryX    func(sql string, args ...interface{}) (pgx.Rows, error)
	QueryRowX func(sql string, args ...interface{}) pgx.Row
}

func (s *VisibilityDBStub) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	if s.ExecX == nil {
		panic("unexpected Exec call")
	}
	return s.ExecX(sql, args...)
}

func (s *VisibilityDBStub) Query(_ context.Context, sql string, args ...interface{}) (pgx.Rows, error) {
	if s.QueryX == nil {
		panic("unexpected Query call")
	}
	return s.QueryX(sql, args...)
}

func (s *VisibilityDBStub) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	if row, ok := MetadataTestQueryRow(sql); ok {
		return row
	}
	if s.QueryRowX == nil {
		return ScriptedRow{Values: []any{int64(0)}}
	}
	return s.QueryRowX(sql, args...)
}

func (s *VisibilityDBStub) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}

type VisibilityRowStub struct {
	ScanX func(dest ...interface{}) error
}

func (r VisibilityRowStub) Scan(dest ...interface{}) error {
	return r.ScanX(dest...)
}

type QuestVisibilityExchangeStub struct {
	banexg.BanExchange
	InfoX *banexg.ExgInfo
}

func (e *QuestVisibilityExchangeStub) Info() *banexg.ExgInfo {
	return e.InfoX
}

type RewriteExecStub struct {
	ExecX func(context.Context, string, ...interface{}) (pgconn.CommandTag, error)
}

func (s *RewriteExecStub) Exec(ctx context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	return s.ExecX(ctx, sql, args...)
}

// questTestFingerprint is the fingerprint qdbx reports for a table with the given schema and rows: it captures a
// scripted table through the public snapshot API.
func QuestTestFingerprint(columns []qdbx.Column, rows [][]any) [sha256.Size]byte {
	columnRows := make([][]any, len(columns))
	for i, c := range columns {
		columnRows[i] = []any{c.Name, c.Type, c.Indexed, c.IndexBlockCapacity, c.SymbolCached, c.SymbolCapacity, c.Designated, c.UpsertKey, c.IndexType, c.IndexInclude}
	}
	db := &VisibilityDBStub{QueryX: func(sql string, _ ...interface{}) (pgx.Rows, error) {
		switch {
		case strings.Contains(sql, "table_columns"):
			return NewInterfaceRows(columnRows), nil
		case strings.Contains(sql, "count(*)"):
			return NewInterfaceRows([][]any{{int32(0), int64(len(rows))}}), nil
		}
		return NewInterfaceRows(rows), nil
	}}
	snapshot, err := qdbx.CaptureTableSnapshot(context.Background(), db, "fingerprint_probe", columns[0].Name, "")
	if err != nil {
		panic(err)
	}
	return snapshot.Fingerprint
}

// holeCoverageRows serves the rows of a sranges_q query: [start, stop, has_data, ts] per span.
type HoleCoverageRows struct {
	StaleCoveredRows
	Spans [][3]int64 // start, stop, has_data (1/0)
}

func (r *HoleCoverageRows) Next() bool {
	r.Idx++
	return r.Idx < len(r.Spans)
}

func (r *HoleCoverageRows) Scan(dest ...any) error {
	span := r.Spans[r.Idx]
	*(dest[0].(*int64)) = span[0]
	*(dest[1].(*int64)) = span[1]
	*(dest[2].(*bool)) = span[2] == 1
	return nil
}

// barProbeRows serves the existence probe of the bar table: n rows of one bar time.
type BarProbeRows struct {
	StaleCoveredRows
	N int
}

func (r *BarProbeRows) Next() bool {
	r.Idx++
	return r.Idx < r.N
}

func (r *BarProbeRows) Scan(dest ...any) error {
	*(dest[0].(*int64)) = 100
	return nil
}

// walProbeDB lets a test script wal_tables() itself; visibilityDBStub answers it
// with a healthy table before the scripted queryRow is consulted.
type WalProbeDB struct{ *VisibilityDBStub }

func (s WalProbeDB) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	return s.QueryRowX(sql, args...)
}

type InterfaceRows struct {
	Rows         [][]any
	Idx          int
	err          error
	ValuesErrAt  int
	ValuesErr    error
	ValuesCalls  *int
	descriptions []pgconn.FieldDescription
}

func NewInterfaceRows(rows [][]any) *InterfaceRows {
	return &InterfaceRows{Rows: rows, Idx: -1, ValuesErrAt: -1}
}

func (r *InterfaceRows) Close() {}

func (r *InterfaceRows) Err() error { return r.err }

func (r *InterfaceRows) CommandTag() pgconn.CommandTag {
	return pgconn.CommandTag{}
}

func (r *InterfaceRows) FieldDescriptions() []pgconn.FieldDescription { return r.descriptions }

func (r *InterfaceRows) RawValues() [][]byte { return nil }

func (r *InterfaceRows) Conn() *pgx.Conn { return nil }

func (r *InterfaceRows) TypeMap() *pgtype.Map { return nil }

func (r *InterfaceRows) Values() ([]any, error) {
	if r.ValuesCalls != nil {
		*r.ValuesCalls++
	}
	if r.Idx == r.ValuesErrAt {
		return nil, r.ValuesErr
	}
	return r.Rows[r.Idx], nil
}

func (r *InterfaceRows) Next() bool {
	r.Idx++
	return r.Idx < len(r.Rows)
}

func (r *InterfaceRows) Scan(dest ...any) error {
	for i, value := range r.Rows[r.Idx] {
		out := reflect.ValueOf(dest[i]).Elem()
		if value == nil {
			out.SetZero()
		} else {
			out.Set(reflect.ValueOf(value))
		}
	}
	return nil
}
