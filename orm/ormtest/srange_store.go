package ormtest

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type SrangeSnapshot struct {
	StartMs int64
	StopMs  int64
	HasData bool
}

func AssertNoOverlapAndNoSameStateTouch(t *testing.T, rows []SrangeSnapshot) {
	AssertNoOverlapAndNoSameStateTouchAt(t, -1, rows)
}

func AssertNoOverlapAndNoSameStateTouchAt(t *testing.T, step int, rows []SrangeSnapshot) {
	t.Helper()
	for i := 1; i < len(rows); i++ {
		prev, cur := rows[i-1], rows[i]
		if cur.StartMs < prev.StopMs {
			t.Fatalf("overlap found at step=%d: prev=%+v cur=%+v rows=%+v", step, prev, cur, rows)
		}
		if cur.StartMs == prev.StopMs && cur.HasData == prev.HasData {
			t.Fatalf("touching ranges with same has_data should be merged at step=%d: prev=%+v cur=%+v rows=%+v", step, prev, cur, rows)
		}
	}
}

type StaleCoveredRangeDB struct{}

func (StaleCoveredRangeDB) Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (StaleCoveredRangeDB) Query(_ context.Context, _ string, args ...interface{}) (pgx.Rows, error) {
	return &StaleCoveredRows{
		Idx:     -1,
		StartMS: args[3].(int64),
		StopMS:  args[4].(int64),
	}, nil
}

func (StaleCoveredRangeDB) QueryRow(context.Context, string, ...interface{}) pgx.Row {
	return staleCoveredRow{}
}

func (StaleCoveredRangeDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

type staleCoveredRow struct{}

func (staleCoveredRow) Scan(...interface{}) error { return nil }

type StaleCoveredRows struct {
	Idx        int
	StartMS    int64
	StopMS     int64
	KnownEmpty bool
}

func (r *StaleCoveredRows) Close() {}

func (r *StaleCoveredRows) Err() error { return nil }

func (r *StaleCoveredRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (r *StaleCoveredRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

func (r *StaleCoveredRows) RawValues() [][]byte { return nil }

func (r *StaleCoveredRows) Conn() *pgx.Conn { return nil }

func (r *StaleCoveredRows) TypeMap() *pgtype.Map { return nil }

func (r *StaleCoveredRows) Values() ([]any, error) { return []any{r.StartMS, r.StopMS, true}, nil }

func (r *StaleCoveredRows) Next() bool {
	r.Idx++
	return r.Idx == 0
}

func (r *StaleCoveredRows) Scan(dest ...any) error {
	*(dest[0].(*int64)) = r.StartMS
	*(dest[1].(*int64)) = r.StopMS
	*(dest[2].(*bool)) = !r.KnownEmpty
	return nil
}
