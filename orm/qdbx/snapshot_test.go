package qdbx

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestVerifyCountsPollsUntilExpected(t *testing.T) {
	vis := &Visibility{Poll: scriptPoll(3)}
	calls := 0
	db := &fakeDB{
		query: func(string, ...any) (pgx.Rows, error) {
			calls++
			if calls < 3 {
				return countRows(map[int32]int64{1: 2}), nil
			}
			return countRows(map[int32]int64{1: 2, 2: 3}), nil
		},
	}

	if err := vis.VerifyCounts(context.Background(), db, "tmp_tbl", map[int32]int64{1: 2, 2: 3}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls < 3 {
		t.Fatalf("expected polling, calls=%d", calls)
	}
}

func TestVerifyCountsRejectsSameTotalWrongDistribution(t *testing.T) {
	vis := &Visibility{Poll: scriptPoll(1)}
	db := &fakeDB{
		query: func(string, ...any) (pgx.Rows, error) {
			return countRows(map[int32]int64{1: 3, 2: 2}), nil
		},
	}

	if err := vis.VerifyCounts(context.Background(), db, "tmp_tbl", map[int32]int64{1: 2, 2: 3}); err == nil {
		t.Fatal("expected snapshot distribution mismatch")
	}
}

func TestVerifyTableSnapshotPropagatesHardQueryFailure(t *testing.T) {
	wantErr := errors.New("table metadata unavailable")
	calls := 0
	db := &fakeDB{
		query: func(string, ...any) (pgx.Rows, error) {
			calls++
			return nil, wantErr
		},
	}
	expected := &TableSnapshot{
		Columns: []Column{{Name: "sid", Type: "INT", UpsertKey: true}},
		Counts:  map[int32]int64{},
	}

	err := (&Visibility{}).VerifyTableSnapshot(context.Background(), db, "tmp", "sid", "", expected)
	if !errors.Is(err, wantErr) {
		t.Fatalf("snapshot verification error = %v, want %v", err, wantErr)
	}
	if calls != 1 {
		t.Fatalf("hard metadata failure was retried %d times", calls)
	}
}

func TestCaptureTableSnapshotPreservesSchemaTypesAndNulls(t *testing.T) {
	columns := []Column{
		{Name: "sid", Type: "INT", UpsertKey: true},
		{Name: "ts", Type: "TIMESTAMP", Designated: true, UpsertKey: true},
		{Name: "metric", Type: "DOUBLE"},
		{Name: "note", Type: "STRING"},
	}
	rows := [][]any{
		{int32(7), time.UnixMilli(123).UTC(), float64(1.25), nil},
		{int32(7), time.UnixMilli(124).UTC(), nil, "second"},
	}
	var fingerprintSQL string
	db := &fakeDB{
		query: func(sql string, _ ...any) (pgx.Rows, error) {
			switch {
			case strings.Contains(sql, "table_columns"):
				return newRows([][]any{{"sid", "INT", false, true}, {"ts", "TIMESTAMP", true, true}, {"metric", "DOUBLE", false, false}, {"note", "STRING", false, false}}), nil
			case strings.Contains(sql, "count(*)"):
				return newRows([][]any{{int32(7), int64(2)}}), nil
			default:
				fingerprintSQL = sql
				return newRows(rows), nil
			}
		},
	}

	snapshot, err := CaptureTableSnapshot(context.Background(), db, "series_q", "sid", "sid = 7")
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.RowCount != int64(len(rows)) {
		t.Fatalf("row count = %d, want %d", snapshot.RowCount, len(rows))
	}
	if snapshot.Fingerprint != testFingerprint(columns, rows) {
		t.Fatal("fingerprint did not include all values")
	}
	if got := snapshot.Columns[2]; got.Name != "metric" || got.Type != "DOUBLE" {
		t.Fatalf("custom column schema lost: %+v", snapshot.Columns)
	}
	for _, column := range []string{`"metric"`, `"note"`} {
		if !strings.Contains(fingerprintSQL, column) {
			t.Fatalf("fingerprint query omitted %s: %s", column, fingerprintSQL)
		}
	}
	if !strings.Contains(fingerprintSQL, `ORDER BY "sid", "ts", "metric", "note"`) || strings.Contains(fingerprintSQL, "LIMIT") {
		t.Fatalf("fingerprint query is not a stable full scan: %s", fingerprintSQL)
	}

	changed := *snapshot
	changed.Fingerprint = testFingerprint(columns, [][]any{
		{int32(7), time.UnixMilli(123).UTC(), float64(1.25), int64(0)},
		rows[1],
	})
	if equalTableSnapshots(&changed, snapshot) {
		t.Fatal("SQL NULL and numeric zero compared equal")
	}
	changed.Fingerprint = testFingerprint(columns, [][]any{
		{int32(7), time.UnixMilli(123).UTC(), float32(1.25), nil},
		rows[1],
	})
	if equalTableSnapshots(&changed, snapshot) {
		t.Fatal("different runtime field types compared equal")
	}
}

func TestCaptureTableSnapshotPropagatesFingerprintRowsError(t *testing.T) {
	wantErr := errors.New("stream read failed")
	db := &fakeDB{
		query: func(sql string, _ ...any) (pgx.Rows, error) {
			if strings.Contains(sql, "table_columns") {
				return newRows([][]any{{"sid", "INT", false, false}}), nil
			}
			if strings.Contains(sql, "count(*)") {
				return newRows([][]any{{int32(1), int64(1)}}), nil
			}
			return &rowsStub{rows: [][]any{{int32(1)}}, idx: -1, valuesErrAt: 0, valuesErr: wantErr}, nil
		},
	}
	_, err := CaptureTableSnapshot(context.Background(), db, "source", "sid", "")
	if !errors.Is(err, wantErr) {
		t.Fatalf("fingerprint rows error = %v, want %v", err, wantErr)
	}

	db.query = func(sql string, _ ...any) (pgx.Rows, error) {
		if strings.Contains(sql, "table_columns") {
			return newRows([][]any{{"sid", "INT", false, false}}), nil
		}
		if strings.Contains(sql, "count(*)") {
			return newRows([][]any{{int32(1), int64(1)}}), nil
		}
		return &rowsStub{rows: [][]any{{int32(1)}}, idx: -1, err: wantErr, valuesErrAt: -1}, nil
	}
	_, err = CaptureTableSnapshot(context.Background(), db, "source", "sid", "")
	if !errors.Is(err, wantErr) {
		t.Fatalf("fingerprint rows.Err = %v, want %v", err, wantErr)
	}
}
