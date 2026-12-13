package series

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestKLineSeriesStoreRejectsReservedColumns(t *testing.T) {
	info := NewKLineSeriesInfo("custom_metric", "1h", []orm.SeriesField{{Name: "open", Type: "float"}})
	if err := validateKLineSeriesInfo(info); err == nil || !strings.Contains(err.Short(), "conflicts with an existing table column") {
		t.Fatalf("expected reserved column error, got %v", err)
	}
}

func TestKLineSeriesStoreIgnoresQuestDBDuplicateColumn(t *testing.T) {
	duplicate := errors.New("duplicate column [name=open_interest]")
	if !ArchiveDialect(true).IgnoreAddColumnError(duplicate) {
		t.Fatal("expected QuestDB duplicate column error to be ignored")
	}
	if ArchiveDialect(true).IgnoreAddColumnError(errors.New("permission denied")) {
		t.Fatal("expected unrelated QuestDB error to be returned")
	}
	if ArchiveDialect(false).IgnoreAddColumnError(duplicate) {
		t.Fatal("expected PostgreSQL duplicate column error to be returned")
	}
}

func TestKLineSeriesStoreBuildsBackendSQL(t *testing.T) {
	field := orm.SeriesField{Name: "metric_value", Type: "float"}
	if got := KLineSeriesTimeColumn(true); got != "ts" {
		t.Fatalf("expected QuestDB time column ts, got %q", got)
	}
	addSQL := ArchiveDialect(true).AddColumnSQL("bar_crypto_1h", field)
	if !strings.Contains(addSQL, `ALTER TABLE "bar_crypto_1h" ADD COLUMN IF NOT EXISTS "metric_value" DOUBLE`) {
		t.Fatalf("unexpected QuestDB add column SQL: %s", addSQL)
	}
	updateSQL := buildKLineSeriesUpdateSQL(orm.SeriesBinding{Table: "bar_crypto_1h", TimeColumn: "ts", SIDColumn: "sid", Fields: []orm.SeriesField{field}})
	if updateSQL != `UPDATE "bar_crypto_1h" SET "metric_value" = $1 WHERE "sid" = $2 AND "ts" = $3` {
		t.Fatalf("unexpected QuestDB update SQL: %s", updateSQL)
	}

	if got := KLineSeriesTimeColumn(false); got != "time" {
		t.Fatalf("expected TimescaleDB time column time, got %q", got)
	}
	addSQL = ArchiveDialect(false).AddColumnSQL("bar_crypto_1h", field)
	if !strings.Contains(addSQL, `ALTER TABLE "bar_crypto_1h" ADD COLUMN IF NOT EXISTS "metric_value" DOUBLE PRECISION`) {
		t.Fatalf("unexpected TimescaleDB add column SQL: %s", addSQL)
	}
	updateSQL = buildKLineSeriesUpdateSQL(orm.SeriesBinding{Table: "bar_crypto_1h", TimeColumn: "time", SIDColumn: "sid", Fields: []orm.SeriesField{field}})
	if updateSQL != `UPDATE "bar_crypto_1h" SET "metric_value" = $1 WHERE "sid" = $2 AND "time" = $3` {
		t.Fatalf("unexpected TimescaleDB update SQL: %s", updateSQL)
	}
}

func TestNormalizeKLineSeriesRowsFillsSidAndSorts(t *testing.T) {
	rows, err := normalizeKLineSeriesRows(7, []*orm.DataRecord{
		{TimeMS: 200, Values: map[string]any{"metric_value": 2.0}},
		{TimeMS: 100, Values: map[string]any{"metric_value": 1.0}},
	})
	if err != nil {
		t.Fatalf("normalizeKLineSeriesRows failed: %v", err)
	}
	if len(rows) != 2 || rows[0].Sid != 7 || rows[0].TimeMS != 100 || rows[1].TimeMS != 200 {
		t.Fatalf("unexpected normalized rows: %+v", rows)
	}
}

func TestScanKLineSeriesRecordPreservesNullFields(t *testing.T) {
	rec, err := scanKLineSeriesRecord(ormtest.RowScannerFunc(func(dest ...any) error {
		*(dest[0].(*int32)) = 7
		*(dest[1].(*int64)) = 100
		*(dest[2].(*sql.NullFloat64)) = sql.NullFloat64{}
		*(dest[3].(*sql.NullFloat64)) = sql.NullFloat64{Float64: 2.5, Valid: true}
		return nil
	}), []orm.SeriesField{
		{Name: "metric_a", Type: "float"},
		{Name: "metric_b", Type: "float"},
	})
	if err != nil {
		t.Fatalf("scanKLineSeriesRecord failed: %v", err)
	}
	if got, ok := rec.Values["metric_a"]; !ok || got != nil {
		t.Fatalf("expected null field key with nil value, got %+v", rec.Values)
	}
	if got := rec.Values["metric_b"]; got != 2.5 {
		t.Fatalf("expected valid field to be scanned, got %+v", rec.Values)
	}
}

func TestNormalizeKLineSeriesRowsAllowsMissingAndExplicitNullFields(t *testing.T) {
	rows, err := normalizeKLineSeriesRows(7, []*orm.DataRecord{
		{TimeMS: 100, Values: nil},
		{TimeMS: 200, Values: map[string]any{"metric_value": nil}},
	})
	if err != nil || len(rows) != 2 {
		t.Fatalf("nullable kline series rows = (%+v, %v), want two rows", rows, err)
	}
}

func TestKLineSeriesStoreEnsureLockedRunsUnderHeldTableReadLock(t *testing.T) {
	storage := storagetest.TestStorage(t, true)

	info := NewKLineSeriesInfo("custom_metric", "1m", []orm.SeriesField{
		{Name: "metric_value", Type: "float"},
		{Name: "note", Type: "string"},
	})
	var statements []string
	db := &ormtest.VisibilityDBStub{ExecX: func(sql string, _ ...interface{}) (pgconn.CommandTag, error) {
		statements = append(statements, sql)
		return pgconn.CommandTag{}, nil
	}, QueryX: func(string, ...interface{}) (pgx.Rows, error) {
		return ormtest.NewInterfaceRows([][]any{{"sid", "INT", false, false}, {"ts", "TIMESTAMP", false, true}}), nil
	}}

	binding := resolveBarSeriesBinding(info, orm.BarFamilyByName(orm.BarFamilyStock), ArchiveDialect(true))
	unlockTable, lockErr := storage.LockCompactTableRead(context.Background(), binding.Table)
	if lockErr != nil {
		t.Fatalf("hold table read lock: %v", lockErr)
	}
	err := (&KLineSeriesStore{Info: info}).ensureLocked(context.Background(), storage.NewQueries(db), binding)
	unlockTable()
	if err != nil {
		t.Fatalf("ensure under held table read lock failed: %v", err)
	}
	if len(statements) != len(info.Binding.Fields) {
		t.Fatalf("expected one DDL statement per field, got %d", len(statements))
	}
	for _, statement := range statements {
		if !strings.Contains(statement, `"bar_stock_1m"`) {
			t.Fatalf("extension column was not added to the target family table: %s", statement)
		}
	}
}

func TestKLineSeriesStoreWithNilStorageDoesNotFallBackToLegacyConnection(t *testing.T) {
	store := NewKLineSeriesStoreWithStorage(&orm.SeriesInfo{Name: "series", TimeFrame: "1m"}, nil)
	_, release, err := store.session(context.Background())
	if err == nil || release != nil || !strings.Contains(err.Error(), "storage is required") {
		t.Fatalf("nil explicit storage session = release present %t, error %v", release != nil, err)
	}
}

// QuestDB rejects ADD COLUMN IF NOT EXISTS of an existing column on a WAL table as a no-op statement: a repeated
// Ensure must read the columns first, and tolerate that answer when another writer added the column meanwhile.
func TestKLineSeriesStoreEnsureIsRepeatableOnQuestDB(t *testing.T) {
	info := NewKLineSeriesInfo("custom_metric", "1m", []orm.SeriesField{{Name: "metric_value", Type: "float"}, {Name: "note", Type: "string"}})
	binding := resolveBarSeriesBinding(info, orm.BarFamilyByName(orm.BarFamilyStock), ArchiveDialect(true))
	noop := errors.New("ERROR: statement is either no-op, or contains multiple transactions, such as 'alter table add column col1, col2', and currently not supported for WAL tables (SQLSTATE 00000)")
	columns := [][]any{{"sid", "INT", false, false}, {"ts", "TIMESTAMP", false, true}}
	var statements []string
	raced := false
	db := &ormtest.VisibilityDBStub{ExecX: func(sql string, _ ...interface{}) (pgconn.CommandTag, error) {
		statements = append(statements, sql)
		if raced {
			return pgconn.CommandTag{}, noop
		}
		for _, field := range info.Binding.Fields {
			if strings.Contains(sql, `"`+field.Name+`"`) {
				columns = append(columns, []any{field.Name, "DOUBLE", false, false})
			}
		}
		return pgconn.CommandTag{}, nil
	}, QueryX: func(sql string, _ ...interface{}) (pgx.Rows, error) {
		if !strings.Contains(sql, "table_columns('bar_stock_1m')") {
			t.Fatalf("columns read from another table: %s", sql)
		}
		if raced {
			return ormtest.NewInterfaceRows(columns[:2]), nil
		}
		return ormtest.NewInterfaceRows(columns), nil
	}}
	q := storagetest.TestQueries(t, db, true)
	store := &KLineSeriesStore{Info: info}
	if err := store.ensureLocked(context.Background(), q, binding); err != nil || len(statements) != 2 {
		t.Fatalf("first ensure: err=%v statements=%v", err, statements)
	}
	if err := store.ensureLocked(context.Background(), q, binding); err != nil || len(statements) != 2 {
		t.Fatalf("second ensure must not re-add existing columns: err=%v statements=%v", err, statements)
	}
	raced = true // the column check misses a column a concurrent writer just added
	if err := store.ensureLocked(context.Background(), q, binding); err != nil || len(statements) != 4 {
		t.Fatalf("no-op answer of QuestDB must be tolerated: err=%v statements=%v", err, statements)
	}
	raced = false
	db.ExecX = func(string, ...interface{}) (pgconn.CommandTag, error) {
		return pgconn.CommandTag{}, errors.New("disk full")
	}
	columns = columns[:2]
	if err := store.ensureLocked(context.Background(), q, binding); err == nil {
		t.Fatal("another DDL failure was swallowed")
	}
	if ArchiveDialect(false).IgnoreAddColumnError(noop) {
		t.Fatal("the QuestDB no-op answer must not be ignored on TimescaleDB")
	}
}

// A column added right before an extension write is unknown to QuestDB readers until the WAL applies the ALTER:
// the visibility wait polls through "Invalid column", times out with an error naming the family table when the
// column never appears, and still stops at once on any other failure.
func TestBarSeriesVisibilityWaitsForAColumnTheWALHasNotAppliedYet(t *testing.T) {
	info := NewKLineSeriesInfo("custom", "1m", []orm.SeriesField{{Name: "metric", Type: "float"}})
	stock := ormtest.BarPeriphInstruments()[orm.BarFamilyStock]
	binding := resolveBarSeriesBinding(info, stock.BarFamily(), ArchiveDialect(true))
	row := &orm.DataRecord{Sid: stock.ID, TimeMS: 100, Values: map[string]any{"metric": 1.5}}
	invalid := errors.New("ERROR: Invalid column: metric (SQLSTATE 00000)")
	calls := 0
	db := &ormtest.VisibilityDBStub{QueryRowX: func(text string, _ ...interface{}) pgx.Row {
		if !strings.Contains(text, `FROM "bar_stock_1m"`) {
			t.Fatalf("visibility read on another table: %s", text)
		}
		calls++
		if calls < 3 {
			return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error { return invalid }}
		}
		return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
			*dest[0].(*int32) = stock.ID
			*dest[1].(*int64) = 100
			*dest[2].(*sql.NullFloat64) = sql.NullFloat64{Float64: 1.5, Valid: true}
			return nil
		}}
	}}
	q := storagetest.TestQueries(t, db, true, storagetest.CompactWaitScript(3))
	if err := waitForQuestBarSeriesVisible(context.Background(), q, info, binding, row); err != nil || calls != 3 {
		t.Fatalf("wait through the unapplied column: err=%v calls=%d", err, calls)
	}

	q = storagetest.TestQueries(t, db, true, storagetest.CompactWaitScript(4))
	db.QueryRowX = func(string, ...interface{}) pgx.Row {
		return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error { return invalid }}
	}
	err := waitForQuestBarSeriesVisible(context.Background(), q, info, binding, row)
	if err == nil || !strings.Contains(err.Short(), "not visible in time: table=bar_stock_1m") {
		t.Fatalf("a column that never becomes visible must time out, got %v", err)
	}
}
