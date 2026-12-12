package qdbx

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"

	"github.com/jackc/pgx/v5"
)

// TableSnapshot fingerprints the rows of a (filtered) table: its schema, the row count per series id and a hash of
// every cell. A rewrite is only swapped in when the new table reproduces the snapshot of the rows it must keep.
type TableSnapshot struct {
	Columns     []Column
	Counts      map[int32]int64
	RowCount    int64
	Fingerprint [sha256.Size]byte
}

// CompactSnapshot fingerprints the live rows (latest version per key, not deleted) of a compacted table.
type CompactSnapshot struct {
	Columns     []Column
	RowCount    int64
	Fingerprint [sha256.Size]byte
}

// QueryCounts returns the row count per series id of the rows selected by predicate (empty = all rows).
func QueryCounts(ctx context.Context, db DB, table, sidColumn, predicate string) (map[int32]int64, error) {
	sqlText := fmt.Sprintf("SELECT %s, count(*) FROM %s", quoteIdent(sidColumn), quoteIdent(table))
	if predicate != "" {
		sqlText += " WHERE " + predicate
	}
	sqlText += fmt.Sprintf(" GROUP BY %s ORDER BY %s", quoteIdent(sidColumn), quoteIdent(sidColumn))
	rows, err := db.Query(ctx, sqlText)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := make(map[int32]int64)
	for rows.Next() {
		var sid int32
		var count int64
		if err := rows.Scan(&sid, &count); err != nil {
			return nil, err
		}
		counts[sid] = count
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return counts, nil
}

// CaptureTableSnapshot reads the snapshot of the rows of table selected by predicate.
func CaptureTableSnapshot(ctx context.Context, db DB, table, sidColumn, predicate string) (*TableSnapshot, error) {
	columns, err := QueryColumns(ctx, db, table)
	if err != nil {
		return nil, err
	}
	if len(columns) == 0 {
		return nil, fmt.Errorf("questdb table %s has no columns", table)
	}
	counts, err := QueryCounts(ctx, db, table, sidColumn, predicate)
	if err != nil {
		return nil, err
	}
	rowCount, fingerprint, err := fingerprintTable(ctx, db, table, columns, predicate)
	if err != nil {
		return nil, err
	}
	var countedRows int64
	for _, count := range counts {
		countedRows += count
	}
	if rowCount != countedRows {
		return nil, fmt.Errorf("questdb table %s row count changed while fingerprinting: got=%d want=%d", table, rowCount, countedRows)
	}
	return &TableSnapshot{Columns: columns, Counts: counts, RowCount: rowCount, Fingerprint: fingerprint}, nil
}

// CaptureCompactSnapshot reads the snapshot of the live rows of a compacted table.
func CaptureCompactSnapshot(ctx context.Context, db DB, table string, spec *CompactSpec) (*CompactSnapshot, error) {
	if spec == nil {
		return nil, fmt.Errorf("compact metadata is nil for table %s", table)
	}
	if spec.LatestByKeys == "" {
		return nil, fmt.Errorf("compact latest-by keys are empty for table %s", table)
	}
	columns, err := QueryColumns(ctx, db, table)
	if err != nil {
		return nil, err
	}
	if len(columns) == 0 {
		return nil, fmt.Errorf("questdb table %s has no columns", table)
	}
	if !HasColumn(columns, "is_deleted") {
		return nil, fmt.Errorf("questdb compact table %s has no is_deleted column", table)
	}
	latestBy, err := quoteIdentifierList(spec.LatestByKeys, columns)
	if err != nil {
		return nil, fmt.Errorf("compact latest-by keys for %s: %w", table, err)
	}
	livePredicate := fmt.Sprintf("coalesce(%s, false) = false", quoteIdent("is_deleted"))
	fromLatest := fmt.Sprintf("FROM (SELECT * FROM %s LATEST BY %s) WHERE %s", quoteIdent(table), latestBy, livePredicate)
	rowCount, fingerprint, err := fingerprintFrom(ctx, db, table, columns, fromLatest)
	if err != nil {
		return nil, err
	}
	return &CompactSnapshot{Columns: columns, RowCount: rowCount, Fingerprint: fingerprint}, nil
}

func equalTableSnapshots(actual, expected *TableSnapshot) bool {
	if actual == nil || expected == nil {
		return actual == expected
	}
	return actual.RowCount == expected.RowCount &&
		equalColumns(actual.Columns, expected.Columns) &&
		reflect.DeepEqual(actual.Counts, expected.Counts) &&
		actual.Fingerprint == expected.Fingerprint
}

func equalCompactSnapshots(actual, expected *CompactSnapshot) bool {
	if actual == nil || expected == nil {
		return actual == expected
	}
	return actual.RowCount == expected.RowCount &&
		equalColumns(actual.Columns, expected.Columns) &&
		actual.Fingerprint == expected.Fingerprint
}

// VerifyTableSnapshot waits until the rows of table selected by predicate reproduce expected. The wait absorbs the
// WAL lag of a table that was just written or swapped; a mismatch after the window is an error, never a verified
// result.
func (v *Visibility) VerifyTableSnapshot(ctx context.Context, db DB, table, sidColumn, predicate string, expected *TableSnapshot) error {
	var actual *TableSnapshot
	ok, err := v.Wait(ctx, v.Read(), func() (bool, error) {
		var err error
		actual, err = CaptureTableSnapshot(ctx, db, table, sidColumn, predicate)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		return equalTableSnapshots(actual, expected), nil
	})
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("rewrite table snapshot mismatch before timeout: table=%s got=%v want=%v", table, actual, expected)
	}
	return nil
}

// VerifyCompactSnapshot is VerifyTableSnapshot for the live rows of a compacted table.
func (v *Visibility) VerifyCompactSnapshot(ctx context.Context, db DB, table string, spec *CompactSpec, expected *CompactSnapshot) error {
	var actual *CompactSnapshot
	ok, err := v.Wait(ctx, v.Read(), func() (bool, error) {
		var err error
		actual, err = CaptureCompactSnapshot(ctx, db, table, spec)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		return equalCompactSnapshots(actual, expected), nil
	})
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("compact rewrite snapshot mismatch before timeout: table=%s got=%v want=%v", table, actual, expected)
	}
	return nil
}

// VerifyCounts waits until the per-series row counts of table equal expected.
func (v *Visibility) VerifyCounts(ctx context.Context, db DB, table string, expected map[int32]int64) error {
	var actual map[int32]int64
	ok, err := v.Wait(ctx, v.Read(), func() (bool, error) {
		rows, err := db.Query(ctx, fmt.Sprintf("SELECT sid, count(*) FROM %s GROUP BY sid ORDER BY sid", table))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		defer rows.Close()
		actual = make(map[int32]int64)
		for rows.Next() {
			var sid int32
			var count int64
			if err := rows.Scan(&sid, &count); err != nil {
				return false, err
			}
			actual[sid] = count
		}
		if err := rows.Err(); err != nil {
			return false, err
		}
		return EqualCounts(actual, expected), nil
	})
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("rewrite snapshot mismatch before timeout: table=%s got=%v want=%v", table, actual, expected)
	}
	return nil
}

func EqualCounts(actual, expected map[int32]int64) bool {
	if len(actual) != len(expected) {
		return false
	}
	for sid, count := range expected {
		if actual[sid] != count {
			return false
		}
	}
	return true
}
