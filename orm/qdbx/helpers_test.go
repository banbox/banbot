package qdbx

import (
	"context"
	"crypto/sha256"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// fakeDB is a scripted SwapDB: every statement goes through the matching hook. A nil Query/QueryRow hook yields
// no rows / a zero count; a nil Exec hook accepts every statement.
type fakeDB struct {
	exec     func(sql string, args ...any) (pgconn.CommandTag, error)
	query    func(sql string, args ...any) (pgx.Rows, error)
	queryRow func(sql string, args ...any) pgx.Row
}

func (d *fakeDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if d.exec == nil {
		return pgconn.CommandTag{}, nil
	}
	return d.exec(sql, args...)
}

func (d *fakeDB) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	if d.query == nil {
		return newRows(nil), nil
	}
	return d.query(sql, args...)
}

func (d *fakeDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	if d.queryRow == nil {
		return rowOf(int64(0))
	}
	return d.queryRow(sql, args...)
}

// rowOf is a pgx.Row that assigns values to the Scan destinations (nil assigns the zero value).
type rowStub struct {
	values []any
	err    error
}

func rowOf(values ...any) pgx.Row { return rowStub{values: values} }

func rowErr(err error) pgx.Row { return rowStub{err: err} }

func (r rowStub) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	for i, value := range r.values {
		out := reflect.ValueOf(dest[i]).Elem()
		if value == nil {
			out.SetZero()
		} else {
			out.Set(reflect.ValueOf(value))
		}
	}
	return nil
}

// rowsStub is a scripted pgx.Rows over rows of Go values.
type rowsStub struct {
	rows         [][]any
	idx          int
	err          error
	valuesErrAt  int
	valuesErr    error
	valuesCalls  *int
	descriptions []pgconn.FieldDescription
}

func newRows(rows [][]any) *rowsStub {
	return &rowsStub{rows: rows, idx: -1, valuesErrAt: -1}
}

func (r *rowsStub) Close()                                       {}
func (r *rowsStub) Err() error                                   { return r.err }
func (r *rowsStub) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *rowsStub) FieldDescriptions() []pgconn.FieldDescription { return r.descriptions }
func (r *rowsStub) RawValues() [][]byte                          { return nil }
func (r *rowsStub) Conn() *pgx.Conn                              { return nil }
func (r *rowsStub) TypeMap() *pgtype.Map                         { return nil }
func (r *rowsStub) Values() ([]any, error) {
	if r.valuesCalls != nil {
		*r.valuesCalls++
	}
	if r.idx == r.valuesErrAt {
		return nil, r.valuesErr
	}
	return r.rows[r.idx], nil
}
func (r *rowsStub) Next() bool {
	r.idx++
	return r.idx < len(r.rows)
}
func (r *rowsStub) Scan(dest ...any) error {
	for i, value := range r.rows[r.idx] {
		out := reflect.ValueOf(dest[i]).Elem()
		if value == nil {
			out.SetZero()
		} else {
			out.Set(reflect.ValueOf(value))
		}
	}
	return nil
}

// countRows serves the rows of a per-series count query.
func countRows(counts map[int32]int64) *rowsStub {
	rows := make([][]any, 0, len(counts))
	for sid, count := range counts {
		rows = append(rows, []any{sid, count})
	}
	return newRows(rows)
}

// scriptPoll checks at most n times without sleeping, like an instant visibility window with n attempts.
func scriptPoll(n int) PollFunc {
	return func(_ context.Context, _ Window, check func() (bool, error)) (bool, error) {
		for i := 0; i < n; i++ {
			ok, err := check()
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	}
}

func fieldDescriptions(names ...string) []pgconn.FieldDescription {
	descriptions := make([]pgconn.FieldDescription, len(names))
	for i, name := range names {
		descriptions[i].Name = name
	}
	return descriptions
}

// testFingerprint is the fingerprint a table with the given schema and rows must report.
func testFingerprint(columns []Column, rows [][]any) [sha256.Size]byte {
	h := sha256.New()
	writeFingerprintHeader(h, columns)
	for _, values := range rows {
		h.Write([]byte{0x52})
		writeFingerprintUint(h, uint64(len(values)))
		for _, value := range values {
			writeFingerprintBytes(h, appendFingerprintValue(nil, value))
		}
	}
	var fingerprint [sha256.Size]byte
	copy(fingerprint[:], h.Sum(nil))
	return fingerprint
}

func joinSQL(statements []string) string { return strings.Join(statements, ";") }

func mustNoErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
