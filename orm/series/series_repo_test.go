package series

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestSeriesRepoLockedInsertDoesNotReacquireTableReadLock(t *testing.T) {
	storage := storagetest.SeriesRepoLeaselessStorage()

	info, sid := ormtest.NewSeriesRepoTestInfo("series_repo_reentry")
	row := &orm.DataRecord{
		Sid: sid, TimeMS: 1_700_000_000_000, EndMS: 1_700_000_086_400_000,
		Values: map[string]any{"value": 1.0},
	}
	unlockRead, err := storage.TableLocks().Read(context.Background(), info.Binding.Table, nil)
	if err != nil {
		t.Fatal(err)
	}
	released := false
	t.Cleanup(func() {
		if !released {
			unlockRead()
		}
	})
	writerAcquired := storagetest.QueueTableWriter(t, storage, info.Binding.Table)

	var execs, queryRows int
	db := &ormtest.VisibilityDBStub{
		ExecX: func(_ string, _ ...interface{}) (pgconn.CommandTag, error) {
			execs++
			return pgconn.CommandTag{}, nil
		},
		QueryRowX: func(_ string, _ ...interface{}) pgx.Row {
			queryRows++
			if queryRows == 1 {
				return ormtest.ScriptedRow{Values: []any{int64(1), int64(1)}}
			}
			return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
				*dest[0].(*int32) = row.Sid
				*dest[1].(*int64) = row.TimeMS
				*dest[2].(*int64) = row.EndMS
				*dest[3].(*sql.NullFloat64) = sql.NullFloat64{Float64: 1, Valid: true}
				return nil
			}}
		},
	}
	q := storage.NewQueries(db).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))
	done := make(chan bool, 1)
	go func() {
		err := (&dbSeriesRepo{}).insertSeriesBatchLocked(context.Background(), q, info, []*orm.DataRecord{row})
		done <- err == nil
	}()
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("locked series insert failed")
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("locked series insert blocked behind its own queued writer")
	}
	if execs != 1 {
		t.Fatalf("expected one insert statement, got %d", execs)
	}

	unlockRead()
	released = true
	select {
	case <-writerAcquired:
	case <-time.After(time.Second):
		t.Fatal("queued table writer did not acquire after read lock release")
	}
}

func TestWaitForQuestSeriesCoverageDeletedClassifiesNoRowsAndHardErrors(t *testing.T) {
	fastRead := ormStorage.WithStorageOptions(func(o *ormStorage.StorageOptions) { o.Visibility.ReadInterval = time.Millisecond })

	info := orm.NewSeriesInfo("macro", "1m", []orm.SeriesField{{Name: "value", Type: "float"}})
	const (
		sid   = int32(7)
		start = int64(100)
		stop  = int64(200)
	)

	t.Run("no rows means not yet visible", func(t *testing.T) {
		calls := 0
		db := &ormtest.VisibilityDBStub{QueryX: func(_ string, _ ...interface{}) (pgx.Rows, error) {
			calls++
			switch calls {
			case 1:
				return nil, pgx.ErrNoRows
			case 2:
				return &ormtest.StaleCoveredRows{Idx: -1, StartMS: start, StopMS: stop, KnownEmpty: true}, nil
			default:
				return ormtest.NewInterfaceRows(nil), nil
			}
		}}
		if err := waitForQuestSeriesCoverageDeletedWithQueries(context.Background(), storagetest.TestQueries(t, db, true, fastRead), info, sid, start, stop); err != nil {
			t.Fatalf("no-row visibility wait: %v", err)
		}
		if calls != 3 {
			t.Fatalf("no-row visibility checks = %d, want 3", calls)
		}
	})

	t.Run("marker hard error is not retried", func(t *testing.T) {
		wantErr := errors.New("sranges marker query failed")
		calls := 0
		db := &ormtest.VisibilityDBStub{QueryX: func(_ string, _ ...interface{}) (pgx.Rows, error) {
			calls++
			return nil, wantErr
		}}
		err := waitForQuestSeriesCoverageDeletedWithQueries(context.Background(), storagetest.TestQueries(t, db, true, fastRead), info, sid, start, stop)
		if !errors.Is(err, wantErr) {
			t.Fatalf("marker visibility error = %v, want %v", err, wantErr)
		}
		if calls != 1 {
			t.Fatalf("marker hard error was retried %d times", calls)
		}
	})

	t.Run("coverage hard error is not retried", func(t *testing.T) {
		wantErr := errors.New("sranges coverage query failed")
		calls := 0
		db := &ormtest.VisibilityDBStub{QueryX: func(_ string, _ ...interface{}) (pgx.Rows, error) {
			calls++
			if calls == 1 {
				return &ormtest.StaleCoveredRows{Idx: -1, StartMS: start, StopMS: stop, KnownEmpty: true}, nil
			}
			return nil, wantErr
		}}
		err := waitForQuestSeriesCoverageDeletedWithQueries(context.Background(), storagetest.TestQueries(t, db, true, fastRead), info, sid, start, stop)
		if !errors.Is(err, wantErr) {
			t.Fatalf("coverage visibility error = %v, want %v", err, wantErr)
		}
		if calls != 2 {
			t.Fatalf("coverage hard error was retried %d times", calls)
		}
	})
}

func TestWaitForQuestSeriesVisibleMatchesExactPendingRow(t *testing.T) {
	info := orm.NewSeriesInfo("macro", "1m", []orm.SeriesField{
		{Name: "value", Type: "float"},
		{Name: "optional_note", Type: "string"},
	})
	pending := &orm.DataRecord{
		Sid:    7,
		TimeMS: 100,
		EndMS:  200,
		Values: map[string]any{"value": 1.25, "optional_note": nil},
	}
	var gotSQL string
	var gotArgs []any
	db := &ormtest.VisibilityDBStub{QueryRowX: func(sqlText string, args ...interface{}) pgx.Row {
		if strings.Contains(sqlText, "wal_tables()") {
			return ormtest.ScriptedRow{Values: []any{int64(1), int64(1)}}
		}
		gotSQL = sqlText
		gotArgs = args
		return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
			*dest[0].(*int32) = pending.Sid
			*dest[1].(*int64) = pending.TimeMS
			*dest[2].(*int64) = pending.EndMS
			*dest[3].(*sql.NullFloat64) = sql.NullFloat64{Float64: 1.25, Valid: true}
			*dest[4].(*sql.NullString) = sql.NullString{}
			return nil
		}}
	}}

	if err := waitForQuestSeriesVisible(context.Background(), storagetest.TestQueries(t, db, true, storagetest.CompactWaitScript(1)), info, pending.Sid, pending.TimeMS, pending); err != nil {
		t.Fatalf("exact pending row visibility: %v", err)
	}
	if strings.Contains(strings.ToLower(gotSQL), "max(") ||
		!strings.Contains(gotSQL, `WHERE "sid" = $1 AND "ts" = $2`) {
		t.Fatalf("visibility query is not an exact sid/timestamp lookup: %s", gotSQL)
	}
	if len(gotArgs) != 2 || gotArgs[0] != int32(7) {
		t.Fatalf("visibility query args = %#v, want sid and timestamp", gotArgs)
	}
	gotTime, ok := gotArgs[1].(time.Time)
	if !ok || gotTime.UnixMilli() != pending.TimeMS {
		t.Fatalf("visibility timestamp arg = %#v, want %dms", gotArgs[1], pending.TimeMS)
	}
}

func TestWaitForQuestSeriesVisibleChecksAllPendingRowsInOneRangeQuery(t *testing.T) {
	info := orm.NewSeriesInfo("macro", "1m", []orm.SeriesField{
		{Name: "value", Type: "float"},
		{Name: "optional_note", Type: "string"},
	})
	pending := []*orm.DataRecord{
		{Sid: 7, TimeMS: 100, EndMS: 200, Values: map[string]any{"value": 1.25, "optional_note": nil}},
		{Sid: 7, TimeMS: 200, EndMS: 300, Values: map[string]any{"value": nil, "optional_note": "ready"}},
	}
	queryCalls := 0
	var gotSQL string
	var gotArgs []any
	db := &ormtest.VisibilityDBStub{
		QueryRowX: func(string, ...interface{}) pgx.Row {
			return ormtest.ScriptedRow{Values: []any{int64(1), int64(1)}}
		},
		QueryX: func(sqlText string, args ...interface{}) (pgx.Rows, error) {
			queryCalls++
			gotSQL = sqlText
			gotArgs = args
			rows := [][]any{
				{int32(7), int64(100), int64(200), sql.NullFloat64{Float64: 1.25, Valid: true}, sql.NullString{}},
			}
			if queryCalls == 2 {
				rows = append(rows, []any{int32(7), int64(200), int64(300), sql.NullFloat64{}, sql.NullString{String: "ready", Valid: true}})
			} else {
				rows = append(rows, []any{int32(7), int64(200), int64(300), sql.NullFloat64{Float64: 9, Valid: true}, sql.NullString{String: "ready", Valid: true}})
			}
			return ormtest.NewInterfaceRows(rows), nil
		},
	}

	if err := waitForQuestSeriesVisible(context.Background(), storagetest.TestQueries(t, db, true, storagetest.CompactWaitScript(2)), info, 7, 200, pending...); err != nil {
		t.Fatalf("all pending rows visibility: %v", err)
	}
	if queryCalls != 2 {
		t.Fatalf("range visibility queries = %d, want one retry after mismatch", queryCalls)
	}
	if strings.Contains(strings.ToLower(gotSQL), "max(") ||
		!strings.Contains(gotSQL, `WHERE "sid" = $1 AND "ts" >= $2 AND "ts" <= $3`) {
		t.Fatalf("visibility query is not a bounded exact-row check: %s", gotSQL)
	}
	if len(gotArgs) != 3 {
		t.Fatalf("range visibility args = %#v, want sid and bounds", gotArgs)
	}
	start, startOK := gotArgs[1].(time.Time)
	stop, stopOK := gotArgs[2].(time.Time)
	if !startOK || !stopOK || start.UnixMilli() != 100 || stop.UnixMilli() != 200 {
		t.Fatalf("range visibility bounds = %#v, want [100,200]ms", gotArgs[1:])
	}
}

func TestWaitForQuestSeriesVisiblePropagatesHardQueryErrors(t *testing.T) {
	info := orm.NewSeriesInfo("macro", "1m", []orm.SeriesField{{Name: "value", Type: "float"}})
	pending := &orm.DataRecord{Sid: 7, TimeMS: 100, EndMS: 200, Values: map[string]any{"value": 1.25}}
	wantErr := errors.New("series visibility query failed")

	t.Run("wal", func(t *testing.T) {
		db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
			return ormtest.ScriptedRow{Err: wantErr}
		}}
		if err := waitForQuestSeriesVisible(context.Background(), storagetest.TestQueries(t, db, true, storagetest.CompactWaitScript(1)), info, 7, 100, pending); !errors.Is(err, wantErr) {
			t.Fatalf("WAL visibility error = %v, want %v", err, wantErr)
		}
	})

	t.Run("exact row scan", func(t *testing.T) {
		calls := 0
		db := &ormtest.VisibilityDBStub{QueryRowX: func(sqlText string, _ ...interface{}) pgx.Row {
			calls++
			if strings.Contains(sqlText, "wal_tables()") {
				return ormtest.ScriptedRow{Values: []any{int64(1), int64(1)}}
			}
			return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error { return wantErr }}
		}}
		if err := waitForQuestSeriesVisible(context.Background(), storagetest.TestQueries(t, db, true, storagetest.CompactWaitScript(1)), info, 7, 100, pending); !errors.Is(err, wantErr) {
			t.Fatalf("exact row visibility error = %v, want %v", err, wantErr)
		}
		if calls != 2 {
			t.Fatalf("exact row query calls = %d, want 2", calls)
		}
	})

	t.Run("range query", func(t *testing.T) {
		queryCalls := 0
		db := &ormtest.VisibilityDBStub{
			QueryRowX: func(string, ...interface{}) pgx.Row {
				return ormtest.ScriptedRow{Values: []any{int64(1), int64(1)}}
			},
			QueryX: func(string, ...interface{}) (pgx.Rows, error) {
				queryCalls++
				return nil, wantErr
			},
		}
		rows := []*orm.DataRecord{
			pending,
			{Sid: 7, TimeMS: 200, EndMS: 300, Values: map[string]any{"value": 2.5}},
		}
		if err := waitForQuestSeriesVisible(context.Background(), storagetest.TestQueries(t, db, true, storagetest.CompactWaitScript(1)), info, 7, 200, rows...); !errors.Is(err, wantErr) {
			t.Fatalf("range visibility error = %v, want %v", err, wantErr)
		}
		if queryCalls != 1 {
			t.Fatalf("range query calls = %d, want 1", queryCalls)
		}
	})
}

func TestSeriesRepoTimescaleRoundTrip(t *testing.T) {
	testutil.RequireIntegration(t)
	runSeriesRepoRoundTrip(t, storagetest.OpenSeriesRepoStorage(t, "timescale"), "timescale")
}

func TestSeriesRepoTimescaleRollbackKeepsRowsAndCoverageAtomic(t *testing.T) {
	testutil.RequireIntegration(t)
	storage := storagetest.OpenSeriesRepoStorage(t, "timescale")

	info, sid := ormtest.NewSeriesRepoTestInfo("series_repo_pg_rollback")
	ctx := context.Background()
	repo := &dbSeriesRepo{storage: storage}
	if err := repo.EnsureSeriesTable(ctx, info); err != nil {
		t.Fatal(err)
	}
	defer storagetest.CleanupSeriesRepoTestTable(t, storage, info)

	q, conn, err := storage.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	q = q.WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))
	tx, write, txErr := q.Begin(ctx)
	if txErr != nil {
		t.Fatal(txErr)
	}
	row := &orm.DataRecord{Sid: sid, TimeMS: 100, EndMS: 300, Values: map[string]any{"value": 1.0}}
	if err := repo.insertSeriesBatch(ctx, write, info, []*orm.DataRecord{row}); err != nil {
		t.Fatal(err)
	}
	if err := On(write).updateSeriesCoverage(ctx, info, sid, row.TimeMS, row.EndMS, []*orm.DataRecord{row}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	var rowCount, rangeCount int
	if err := q.DB.QueryRow(ctx, fmt.Sprintf("SELECT count(*) FROM %s", ormStorage.QuoteIdent(info.Binding.Table))).Scan(&rowCount); err != nil {
		t.Fatal(err)
	}
	if err := q.DB.QueryRow(ctx, `SELECT count(*) FROM sranges WHERE sid = $1 AND tbl = $2 AND timeframe = $3`,
		sid, info.Binding.Table, info.TimeFrame).Scan(&rangeCount); err != nil {
		t.Fatal(err)
	}
	if rowCount != 0 || rangeCount != 0 {
		t.Fatalf("outer rollback leaked state: rows=%d ranges=%d", rowCount, rangeCount)
	}
}

func TestSeriesRepoTimescaleWriteRollsBackWhenCoverageFails(t *testing.T) {
	testutil.RequireIntegration(t)
	storage := storagetest.OpenSeriesRepoStorage(t, "timescale")

	info, sid := ormtest.NewSeriesRepoTestInfo("series_repo_pg_coverage_fail")
	ctx := context.Background()
	repo := &dbSeriesRepo{storage: storage}
	if err := repo.EnsureSeriesTable(ctx, info); err != nil {
		t.Fatal(err)
	}
	defer storagetest.CleanupSeriesRepoTestTable(t, storage, info)

	row := &orm.DataRecord{Sid: sid + 1, TimeMS: 100, EndMS: 200, Values: map[string]any{"value": 1.0}}
	if err := repo.WriteSeriesBatch(ctx, info, sid, []*orm.DataRecord{row}); err == nil {
		t.Fatal("expected coverage identity mismatch")
	}
	q, conn, err := storage.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	q = q.WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))
	var count int
	if err := q.DB.QueryRow(ctx, fmt.Sprintf("SELECT count(*) FROM %s", ormStorage.QuoteIdent(info.Binding.Table))).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("failed coverage update left %d physical rows", count)
	}
}

func TestSeriesRepoTimescaleShorterUpsertClearsStaleCoverage(t *testing.T) {
	testutil.RequireIntegration(t)
	storage := storagetest.OpenSeriesRepoStorage(t, "timescale")

	info, sid := ormtest.NewSeriesRepoTestInfo("series_repo_pg_shrink")
	ctx := context.Background()
	repo := NewSeriesRepo(storage)
	store := NewSeriesStore(repo)
	defer storagetest.CleanupSeriesRepoTestTable(t, storage, info)
	target := &orm.Instrument{ID: sid}
	row := &orm.DataRecord{Sid: sid, TimeMS: 100, EndMS: 300, Values: map[string]any{"value": 1.0}}
	if err := store.WriteBatch(ctx, info, target, []*orm.DataRecord{row}); err != nil {
		t.Fatal(err)
	}
	shorter := *row
	shorter.EndMS = 200
	if err := store.WriteBatch(ctx, info, target, []*orm.DataRecord{&shorter}); err != nil {
		t.Fatal(err)
	}
	start, stop, err := repo.GetSeriesRange(ctx, info, sid)
	if err != nil {
		t.Fatal(err)
	}
	if start != 100 || stop != 200 {
		t.Fatalf("shorter upsert retained stale coverage: [%d,%d)", start, stop)
	}
}

func TestSeriesRepoQuestDBRoundTrip(t *testing.T) {
	testutil.RequireIntegration(t)
	runSeriesRepoRoundTrip(t, storagetest.OpenSeriesRepoStorage(t, "quest"), "quest")
}

func runSeriesRepoRoundTrip(t *testing.T, storage *ormStorage.Storage, backend string) {
	t.Helper()
	repo := NewSeriesRepo(storage)
	tableName := fmt.Sprintf("series_repo_%s_%d", backend, time.Now().UnixNano())
	info := &orm.SeriesInfo{
		Name:      "macro_test",
		TimeFrame: "1d",
		Binding: orm.SeriesBinding{
			Table:      tableName,
			TimeColumn: "ts",
			EndColumn:  "end_ms",
			SIDColumn:  "sid",
			Fields: []orm.SeriesField{
				{Name: "value", Type: "float", Role: "value"},
				{Name: "label", Type: "string", Role: "custom"},
				{Name: "payload", Type: "json", Role: "custom"},
			},
		},
	}
	ctx := context.Background()
	if err := repo.EnsureSeriesTable(ctx, info); err != nil {
		t.Fatalf("EnsureSeriesTable failed: %v", err)
	}
	sid := int32(time.Now().UnixNano()%1_000_000) + 1 // never 0: the clock has microsecond resolution here, so the remainder is 0 once in a thousand
	startMS := int64(1_700_000_000_000)
	rows := []*orm.DataRecord{
		{
			Sid:    sid,
			TimeMS: startMS,
			EndMS:  startMS + 86_400_000,
			Closed: true,
			Values: map[string]any{
				"value":   12.5,
				"label":   "fred",
				"payload": map[string]any{"source": backend},
			},
		},
		{
			Sid:    sid,
			TimeMS: startMS + 86_400_000,
			EndMS:  startMS + 172_800_000,
			Closed: true,
			Values: map[string]any{
				"value":   13.5,
				"label":   "wind",
				"payload": `{"source":"alt"}`,
			},
		},
	}
	store := NewSeriesStore(repo)
	target := &orm.Instrument{ID: sid}
	if err := store.WriteBatch(ctx, info, target, rows); err != nil {
		t.Fatalf("WriteBatch failed: %v", err)
	}
	got, err := repo.QuerySeriesRange(ctx, info, sid, rows[0].TimeMS, rows[len(rows)-1].EndMS, 10)
	if err != nil {
		t.Fatalf("QuerySeriesRange failed: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(got))
	}
	if got[0].Sid != sid || got[0].Values["label"] != "fred" {
		t.Fatalf("unexpected first row: %+v", got[0])
	}
	if got[1].Values["label"] != "wind" {
		t.Fatalf("unexpected second row: %+v", got[1])
	}
	updated := *rows[1]
	updated.Values = map[string]any{"value": 14.5, "label": "revised", "payload": `{"source":"update"}`}
	if err := store.WriteBatch(ctx, info, target, []*orm.DataRecord{&updated}); err != nil {
		t.Fatalf("update WriteBatch failed: %v", err)
	}
	got, err = repo.QuerySeriesRange(ctx, info, sid, rows[0].TimeMS, rows[len(rows)-1].EndMS, 10)
	if err != nil || len(got) != 2 || got[1].Values["label"] != "revised" {
		t.Fatalf("updated series rows=%+v err=%v", got, err)
	}
	if start, stop, err := repo.GetSeriesRange(ctx, info, sid); err != nil {
		t.Fatalf("GetSeriesRange failed: %v", err)
	} else if start != rows[0].TimeMS || stop != rows[len(rows)-1].EndMS {
		t.Fatalf("unexpected series range: start=%d stop=%d", start, stop)
	}
	if err := repo.DeleteSeriesRange(ctx, info, sid, rows[0].TimeMS, rows[0].EndMS); err != nil {
		t.Fatalf("DeleteSeriesRange failed: %v", err)
	}
	got, err = repo.QuerySeriesRange(ctx, info, sid, rows[0].TimeMS, rows[len(rows)-1].EndMS, 10)
	if err != nil {
		t.Fatalf("QuerySeriesRange after delete failed: %v", err)
	}
	if len(got) != 1 || got[0].TimeMS != rows[1].TimeMS {
		t.Fatalf("expected only second row after delete, got %+v", got)
	}
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	spans, spanErr := On(q).ListSRanges(ctx, sid, info.Binding.Table, info.TimeFrame,
		rows[0].TimeMS, rows[len(rows)-1].EndMS)
	conn.Release()
	if spanErr != nil || !ormtest.HasSeriesGap(spans, rows[0].TimeMS, rows[0].EndMS) {
		t.Fatalf("deleted gap spans=%+v err=%v", spans, spanErr)
	}
	if backend == "quest" {
		storagetest.AssertQuestSeriesPhysicalRows(t, storage, info, sid, 1)
	}
	storagetest.CleanupSeriesRepoTestTable(t, storage, info)
}

func TestSeriesRepoQuestDBDeleteHidesMiddleHole(t *testing.T) {
	testutil.RequireIntegration(t)
	storage := storagetest.OpenSeriesRepoStorage(t, "quest")
	repo := NewSeriesRepo(storage)
	tableName := fmt.Sprintf("series_repo_quest_hole_%d", time.Now().UnixNano())
	info := &orm.SeriesInfo{
		Name:      "macro_test",
		TimeFrame: "1d",
		Binding: orm.SeriesBinding{
			Table:      tableName,
			TimeColumn: "ts",
			EndColumn:  "end_ms",
			SIDColumn:  "sid",
			Fields: []orm.SeriesField{
				{Name: "value", Type: "float", Role: "value"},
			},
		},
	}
	ctx := context.Background()
	if err := repo.EnsureSeriesTable(ctx, info); err != nil {
		t.Fatalf("EnsureSeriesTable failed: %v", err)
	}
	defer storagetest.CleanupSeriesRepoTestTable(t, storage, info)

	sid := int32(time.Now().UnixNano()%1_000_000) + 1 // never 0: the clock has microsecond resolution here, so the remainder is 0 once in a thousand
	startMS := int64(1_700_000_000_000)
	dayMS := int64(86_400_000)
	rows := make([]*orm.DataRecord, 0, 3)
	for i := 0; i < 3; i++ {
		ts := startMS + int64(i)*dayMS
		rows = append(rows, &orm.DataRecord{
			Sid:    sid,
			TimeMS: ts,
			EndMS:  ts + dayMS,
			Closed: true,
			Values: map[string]any{"value": float64(i)},
		})
	}
	if err := repo.InsertSeriesBatch(ctx, info, rows); err != nil {
		t.Fatalf("InsertSeriesBatch failed: %v", err)
	}
	if err := repo.UpdateSeriesRange(ctx, info, sid, rows[0].TimeMS, rows[len(rows)-1].EndMS); err != nil {
		t.Fatalf("UpdateSeriesRange failed: %v", err)
	}
	if err := repo.DeleteSeriesRange(ctx, info, sid, rows[1].TimeMS, rows[1].EndMS); err != nil {
		t.Fatalf("DeleteSeriesRange failed: %v", err)
	}
	got, err := repo.QuerySeriesRange(ctx, info, sid, rows[0].TimeMS, rows[len(rows)-1].EndMS, 10)
	if err != nil {
		t.Fatalf("QuerySeriesRange after middle delete failed: %v", err)
	}
	if len(got) != 2 || got[0].TimeMS != rows[0].TimeMS || got[1].TimeMS != rows[2].TimeMS {
		t.Fatalf("expected first and third rows after middle delete, got %+v", got)
	}
	storagetest.AssertQuestSeriesPhysicalRows(t, storage, info, sid, 3)
}

func TestSeriesRepoRejectsInvalidInfo(t *testing.T) {
	repo := NewSeriesRepo(storagetest.TestStorage(t, true))
	err := repo.EnsureSeriesTable(context.Background(), &orm.SeriesInfo{
		Name:      "bad",
		TimeFrame: "1d",
		Binding: orm.SeriesBinding{
			Table:      "bad_series",
			TimeColumn: "ts",
			EndColumn:  "end_ms",
			SIDColumn:  "sid",
			Fields: []orm.SeriesField{
				{Name: "payload", Type: "unknown"},
			},
		},
	})
	if err == nil {
		t.Fatalf("expected invalid field type to fail")
	}
}

func TestValidateSeriesInfoDefaultsSIDColumn(t *testing.T) {
	info := &orm.SeriesInfo{
		Name:      "macro_default_sid",
		TimeFrame: "1d",
		Binding: orm.SeriesBinding{
			Table:      "macro_default_sid",
			TimeColumn: "ts",
			EndColumn:  "end_ms",
			Fields: []orm.SeriesField{
				{Name: "value", Type: "float"},
			},
		},
	}
	if err := ValidateSeriesInfo(info); err != nil {
		t.Fatalf("expected empty SIDColumn to default to sid, got error: %v", err)
	}
	if got := orm.NormalizedSeriesBinding(info.Binding).SIDColumn; got != "sid" {
		t.Fatalf("expected default sid column, got %q", got)
	}
}

func TestBuildSeriesConflictAssignmentsDeduplicatesStructuralColumns(t *testing.T) {
	assigns := buildSeriesConflictAssignments(orm.SeriesBinding{
		SIDColumn:  "instrument_id",
		TimeColumn: "event_time",
		EndColumn:  "end_ms",
		Fields: []orm.SeriesField{
			{Name: "end_ms"},
			{Name: "spread"},
			{Name: "spread"},
			{Name: "instrument_id"},
			{Name: "event_time"},
			{Name: "label"},
		},
	})
	want := []string{
		`"end_ms" = EXCLUDED."end_ms"`,
		`"spread" = EXCLUDED."spread"`,
		`"label" = EXCLUDED."label"`,
	}
	if !reflect.DeepEqual(assigns, want) {
		t.Fatalf("conflict assignments = %v, want %v", assigns, want)
	}
}
