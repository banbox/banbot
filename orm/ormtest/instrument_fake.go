package ormtest

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// fakeScan assigns one row of column values to Scan destinations the way a driver does: a value goes into a
// plain or a nullable (pointer) destination, nil leaves the zero value, and a timestamp read into an integer
// destination is its UTC microseconds (`cast(ts as long)`).
func fakeScan(dest []any, vals []any) error {
	if len(dest) != len(vals) {
		return fmt.Errorf("fake scan: %d destinations for %d columns", len(dest), len(vals))
	}
	timeType := reflect.TypeOf(time.Time{})
	for i, v := range vals {
		out := reflect.ValueOf(dest[i]).Elem()
		if v == nil {
			out.SetZero()
			continue
		}
		base := out.Type()
		if base.Kind() == reflect.Pointer {
			base = base.Elem()
		}
		if ts, ok := v.(time.Time); ok && base != timeType {
			v = ts.UnixMicro()
		}
		val := reflect.ValueOf(v)
		if !val.Type().ConvertibleTo(base) {
			return fmt.Errorf("fake scan: column %d: cannot scan %T into %s", i, v, out.Type())
		}
		if out.Kind() == reflect.Pointer {
			ptr := reflect.New(base)
			ptr.Elem().Set(val.Convert(base))
			out.Set(ptr)
		} else {
			out.Set(val.Convert(base))
		}
	}
	return nil
}

// fakeRow is one result row (or an error) of a QueryRow double.
type FakeRow struct {
	Vals []any
	Err  error
}

func (r FakeRow) Scan(dest ...any) error {
	if r.Err != nil {
		return r.Err
	}
	return fakeScan(dest, r.Vals)
}

// fakeRows is a pgx.Rows double over rows of column values.
type fakeRows struct {
	rows [][]any
	idx  int
}

func NewFakeRows(rows [][]any) *fakeRows { return &fakeRows{rows: rows, idx: -1} }

func (r *fakeRows) Close() {}

func (r *fakeRows) Err() error { return nil }

func (r *fakeRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (r *fakeRows) RawValues() [][]byte { return nil }

func (r *fakeRows) Conn() *pgx.Conn { return nil }

func (r *fakeRows) TypeMap() *pgtype.Map { return nil }

func (r *fakeRows) Values() ([]any, error) { return r.rows[r.idx], nil }

func (r *fakeRows) Next() bool { r.idx++; return r.idx < len(r.rows) }

func (r *fakeRows) Scan(dest ...any) error { return fakeScan(dest, r.rows[r.idx]) }

// instrumentRowValues is the stored row of an instrument in instrumentColumns order, ts as UTC microseconds.
func InstrumentRowValues(item *orm.Instrument) []any {
	args, err := orm.InstrumentArgs(item, item.Ver)
	if err != nil {
		panic(err)
	}
	return args
}

// instrumentFakeRow is the row a SELECT of instrumentColumns returns for item.
func InstrumentFakeRow(item *orm.Instrument) FakeRow {
	return FakeRow{Vals: InstrumentRowValues(item)}
}

// instrumentFromArgs decodes the 36 insert arguments of one version (instrumentArgs) the way the database
// would return the row: through scanInstrument.
func InstrumentFromArgs(args []any) *orm.Instrument {
	item, err := orm.ScanInstrument(FakeRow{Vals: args[:36]})
	if err != nil {
		panic(err)
	}
	return item
}

type MemInsVersion struct {
	Ins     *orm.Instrument
	Deleted bool
	Wait    int // QuestDB: reads of the table left before the row is visible; < 0 = never
}

type MemAliasVersion struct {
	Alias   orm.SymbolAlias
	Ts      time.Time
	Deleted bool
	Wait    int
}

func MemAliasKey(a orm.SymbolAlias) string {
	return fmt.Sprintf("%s\x00%s\x00%d", a.Source, a.RawID, a.StartMs)
}

func FastWaitsTweak(timeout time.Duration) func(*qdbx.Visibility) {
	return func(vis *qdbx.Visibility) { vis.ReadTimeout, vis.ReadInterval = timeout, time.Millisecond }
}

func PollCountTweak(polls *int) func(*qdbx.Visibility) {
	return func(vis *qdbx.Visibility) {
		inner := vis.Poll
		if inner == nil {
			inner = qdbx.Poll
		}
		vis.Poll = func(ctx context.Context, w qdbx.Window, check func() (bool, error)) (bool, error) {
			return inner(ctx, w, func() (bool, error) {
				*polls++
				return check()
			})
		}
	}
}
