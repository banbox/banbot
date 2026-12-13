package series

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestSeriesStoreWriteBatchNormalizesAndUpdatesCoverage(t *testing.T) {
	repo := &ormtest.StubStoreRepo{}
	store := NewSeriesStore(repo)
	info := ormtest.TestSeriesInfo("funding_rate")
	target := &orm.Instrument{ID: 9, Scope: "custom", Symbol: "BTCUSDT"}
	rows := []*orm.DataRecord{
		{TimeMS: 60_000, EndMS: 120_000, Values: map[string]any{"value": 0.2}},
		{TimeMS: 0, EndMS: 60_000, Values: map[string]any{"value": 0.1}},
	}

	if err := store.WriteBatch(context.Background(), info, target, rows); err != nil {
		t.Fatalf("WriteBatch failed: %v", err)
	}
	if repo.InsertCalls != 1 || repo.CoverageCalls != 1 {
		t.Fatalf("expected one insert and coverage update, got insert=%d coverage=%d", repo.InsertCalls, repo.CoverageCalls)
	}
	if len(repo.Inserted) != 2 {
		t.Fatalf("expected 2 inserted rows, got %+v", repo.Inserted)
	}
	if repo.Inserted[0].Sid != target.ID || repo.Inserted[1].Sid != target.ID {
		t.Fatalf("expected target sid to be filled, got %+v", repo.Inserted)
	}
	if repo.Inserted[0].TimeMS != 0 || repo.Inserted[1].TimeMS != 60_000 {
		t.Fatalf("expected rows sorted by time, got %+v", repo.Inserted)
	}
}

func TestSeriesStoreReadConvertsRecordsToEvents(t *testing.T) {
	repo := &ormtest.StubStoreRepo{QueryRows: []*orm.DataRecord{{
		Sid:    7,
		TimeMS: 10,
		EndMS:  20,
		Closed: true,
		Values: map[string]any{"value": 1.2},
	}}}
	store := NewSeriesStore(repo)
	info := ormtest.TestSeriesInfo("position")
	target := &orm.Instrument{ID: 7, Scope: "custom", Symbol: "net_position"}

	got, err := store.Read(context.Background(), info, target, 0, 100, 10)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 event, got %+v", got)
	}
	if got[0].Source != info.Name || got[0].Sid != target.ID || got[0].Ins != target {
		t.Fatalf("unexpected event identity: %+v", got[0])
	}
}

func TestSeriesStoreWriteSeriesBatchNormalizesEvents(t *testing.T) {
	repo := &ormtest.StubStoreRepo{}
	store := NewSeriesStore(repo)
	info := ormtest.TestSeriesInfo("funding_rate")
	target := &orm.Instrument{ID: 9, Scope: "custom", Symbol: "BTCUSDT"}
	rows := []*orm.DataSeries{
		{Source: info.Name, TimeMS: 60_000, EndMS: 120_000, TimeFrame: info.TimeFrame, Values: map[string]any{"value": 0.2}},
		{Source: info.Name, TimeMS: 0, EndMS: 60_000, TimeFrame: info.TimeFrame, Values: map[string]any{"value": 0.1}},
	}

	if err := store.WriteSeriesBatch(context.Background(), info, target, rows); err != nil {
		t.Fatalf("WriteSeriesBatch failed: %v", err)
	}
	if repo.InsertCalls != 1 || repo.CoverageCalls != 1 {
		t.Fatalf("expected one insert and coverage update, got insert=%d coverage=%d", repo.InsertCalls, repo.CoverageCalls)
	}
	if len(repo.Inserted) != 2 || repo.Inserted[0].Sid != target.ID || repo.Inserted[0].TimeMS != 0 {
		t.Fatalf("expected events converted to sorted target records, got %+v", repo.Inserted)
	}
}

func TestSeriesStoreDeleteUsesRepositoryContract(t *testing.T) {
	repo := &ormtest.StubStoreRepo{}
	store := NewSeriesStore(repo)
	info := ormtest.TestSeriesInfo("custom_metric")
	target := &orm.Instrument{ID: 3, Scope: "custom", Symbol: "latency"}

	if err := store.Delete(context.Background(), info, target, 10, 20); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if repo.DeleteCalls != 1 {
		t.Fatalf("expected repository delete call, got %d", repo.DeleteCalls)
	}
}

func TestSeriesStoreUpdateCoverageUsesRepositoryContract(t *testing.T) {
	repo := &ormtest.StubStoreRepo{}
	store := NewSeriesStore(repo)
	info := ormtest.TestSeriesInfo("custom_metric")
	target := &orm.Instrument{ID: 3, Scope: "custom", Symbol: "latency"}

	if err := store.UpdateCoverage(context.Background(), info, target, 10, 20, nil); err != nil {
		t.Fatalf("UpdateCoverage failed: %v", err)
	}
	if repo.CoverageCalls != 1 {
		t.Fatalf("expected repository coverage call, got %d", repo.CoverageCalls)
	}
}

func TestSeriesStoreFillMissingFetchesOnlyRepositoryGaps(t *testing.T) {
	repo := &ormtest.StubStoreRepo{Missing: []orm.MSRange{
		{Start: 100, Stop: 200},
		{Start: 300, Stop: 400},
	}}
	store := NewSeriesStore(repo)
	info := ormtest.TestSeriesInfo("macro")
	target := &orm.Instrument{ID: 4, Scope: "custom", Symbol: "CPI_US"}
	var fetched []orm.MSRange

	err := store.FillMissing(context.Background(), info, target, 0, 500,
		func(ctx context.Context, got *orm.Instrument, startMS, endMS int64) ([]*orm.DataRecord, error) {
			if got != target {
				t.Fatalf("expected target exsymbol to be passed through")
			}
			fetched = append(fetched, orm.MSRange{Start: startMS, Stop: endMS})
			return []*orm.DataRecord{{TimeMS: startMS, EndMS: endMS, Values: map[string]any{"value": 1.0}}}, nil
		})
	if err != nil {
		t.Fatalf("FillMissing failed: %v", err)
	}
	if repo.MissingCalls != 1 || repo.InsertCalls != 2 || repo.CoverageCalls != 2 {
		t.Fatalf("expected missing once plus write per gap, got missing=%d insert=%d coverage=%d",
			repo.MissingCalls, repo.InsertCalls, repo.CoverageCalls)
	}
	if len(fetched) != 2 || fetched[0].Start != 100 || fetched[1].Start != 300 {
		t.Fatalf("unexpected fetched gaps: %+v", fetched)
	}
}

func TestSeriesStoreFillMissingMarksEmptyFetchAsCoverageHole(t *testing.T) {
	repo := &ormtest.StubStoreRepo{Missing: []orm.MSRange{{Start: 100, Stop: 200}}}
	store := NewSeriesStore(repo)
	info := ormtest.TestSeriesInfo("macro")
	target := &orm.Instrument{ID: 4, Scope: "custom", Symbol: "CPI_US"}

	err := store.FillMissing(context.Background(), info, target, 0, 500,
		func(ctx context.Context, got *orm.Instrument, startMS, endMS int64) ([]*orm.DataRecord, error) {
			return nil, nil
		})
	if err != nil {
		t.Fatalf("FillMissing failed: %v", err)
	}
	if repo.InsertCalls != 0 {
		t.Fatalf("expected empty fetch to skip insert, got %d insert calls", repo.InsertCalls)
	}
	if repo.CoverageCalls != 1 || repo.CoverageStart != 100 || repo.CoverageEnd != 200 || len(repo.CoverageRows) != 0 {
		t.Fatalf("expected empty fetch to mark gap as coverage hole, got calls=%d start=%d end=%d rows=%+v",
			repo.CoverageCalls, repo.CoverageStart, repo.CoverageEnd, repo.CoverageRows)
	}
}

type seriesRepoOnly struct {
	SeriesRepo
}

func TestSeriesStorePassesContextThroughUnchanged(t *testing.T) {
	repo := &ormtest.ContextRecordingSeriesRepo{StubStoreRepo: &ormtest.StubStoreRepo{}}
	store := NewSeriesStore(repo)
	info := ormtest.TestSeriesInfo("context_passthrough")
	target := &orm.Instrument{ID: 3, Scope: "custom", Symbol: "latency"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := store.WriteBatch(ctx, info, target, []*orm.DataRecord{{TimeMS: 10, EndMS: 20, Values: map[string]any{"value": nil}}})
	if err != nil {
		t.Fatalf("WriteBatch failed: %v", err)
	}
	if len(repo.Contexts) != 2 {
		t.Fatalf("repository context calls = %d, want 2", len(repo.Contexts))
	}
	for i, got := range repo.Contexts {
		if got != ctx {
			t.Fatalf("repository context %d was wrapped or replaced", i)
		}
	}
}

func TestSeriesStoreMissingRejectsRepoWithoutRangeSupport(t *testing.T) {
	store := NewSeriesStore(seriesRepoOnly{SeriesRepo: &ormtest.StubStoreRepo{}})
	info := ormtest.TestSeriesInfo("macro")
	target := &orm.Instrument{ID: 4, Scope: "custom", Symbol: "CPI_US"}

	_, err := store.Missing(context.Background(), info, target, 0, 500)
	if err == nil || !strings.Contains(err.Short(), "does not support missing range queries") {
		t.Fatalf("expected unsupported range repository error, got %v", err)
	}
}

func TestAnsweredSeriesRangesIncludesKnownEmptySpans(t *testing.T) {
	spans := []*orm.SRange{
		{StartMs: 100, StopMs: 200, HasData: false},
		{StartMs: 200, StopMs: 300, HasData: true},
	}
	missing := orm.SubtractMSRanges(orm.MSRange{Start: 100, Stop: 400}, answeredSeriesRanges(spans))
	if len(missing) != 1 || missing[0] != (orm.MSRange{Start: 300, Stop: 400}) {
		t.Fatalf("known-empty and data-bearing spans must both answer missing queries, got %+v", missing)
	}
}

func TestNormalizeDataRecordsRejectsSidMismatch(t *testing.T) {
	_, err := NormalizeDataRecords(1, []*orm.DataRecord{{Sid: 2, TimeMS: 0, EndMS: 1}})
	if err == nil || !strings.Contains(err.Short(), "does not match") {
		t.Fatalf("expected sid mismatch error, got %v", err)
	}
}

func TestSeriesDynamicFieldsAreNullable(t *testing.T) {
	fields := []orm.SeriesField{
		{Name: "float_value", Type: "float"},
		{Name: "int_value", Type: "int"},
		{Name: "text_value", Type: "string"},
		{Name: "bool_value", Type: "bool"},
		{Name: "json_value", Type: "json"},
	}
	info := orm.NewSeriesInfo("nullable", "1m", fields)
	ddl := ArchiveDialect(false).SeriesTableDDL(info)
	for _, field := range fields {
		if strings.Contains(ddl, storage.QuoteIdent(field.Name)+" "+ArchiveDialect(false).SeriesColumnType(field.Type)+" NOT NULL") {
			t.Fatalf("dynamic field must be nullable: %s", ddl)
		}
	}

	var args []any
	db := &ormtest.VisibilityDBStub{ExecX: func(_ string, got ...interface{}) (pgconn.CommandTag, error) {
		args = append([]any(nil), got...)
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	}}
	row := &orm.DataRecord{Sid: 7, TimeMS: 100, EndMS: 200, Values: map[string]any{"float_value": nil}}
	if err := (&dbSeriesRepo{}).insertSeriesBatch(context.Background(), storagetest.TestQueries(t, db, false), info, []*orm.DataRecord{row}); err != nil {
		t.Fatalf("insert nullable series row: %v", err)
	}
	for i, got := range args[3:] {
		if got != nil {
			t.Fatalf("dynamic arg %d = %#v, want SQL NULL", i, got)
		}
	}
}

func TestScanSeriesRecordPreservesNullFieldsAndTypes(t *testing.T) {
	fields := []orm.SeriesField{
		{Name: "float_value", Type: "float"},
		{Name: "int_value", Type: "int"},
		{Name: "text_value", Type: "string"},
		{Name: "bool_value", Type: "bool"},
		{Name: "json_value", Type: "json"},
	}
	rec, err := scanSeriesRecord(ormtest.RowScannerFunc(func(dest ...any) error {
		*dest[0].(*int32) = 7
		*dest[1].(*int64) = 100
		*dest[2].(*int64) = 200
		*dest[3].(*sql.NullFloat64) = sql.NullFloat64{Float64: 1.25, Valid: true}
		*dest[4].(*sql.NullInt64) = sql.NullInt64{Int64: 4, Valid: true}
		*dest[5].(*sql.NullString) = sql.NullString{}
		*dest[6].(*sql.NullBool) = sql.NullBool{Bool: true, Valid: true}
		*dest[7].(*sql.NullString) = sql.NullString{String: `{"ok":true}`, Valid: true}
		return nil
	}), fields)
	if err != nil {
		t.Fatalf("scan nullable series row: %v", err)
	}
	if rec.Values["float_value"] != 1.25 || rec.Values["int_value"] != int64(4) || rec.Values["bool_value"] != true || rec.Values["json_value"] != `{"ok":true}` {
		t.Fatalf("scanned field types changed: %+v", rec.Values)
	}
	if got, ok := rec.Values["text_value"]; !ok || got != nil {
		t.Fatalf("SQL NULL mapping = (%#v, %v), want present nil", got, ok)
	}
}

func TestQuestSeriesRewritePredicateKeepsOtherSidsAndCoveredRows(t *testing.T) {
	binding := orm.SeriesBinding{Table: "funding_rate_1h", TimeColumn: "ts", EndColumn: "end_ms", SIDColumn: "sid"}
	got := questSeriesRewritePredicate(binding, 7, []orm.MSRange{
		{Start: 1_000, Stop: 2_000},
		{Start: 3_000, Stop: 4_000},
	})
	for _, want := range []string{
		`"sid" <> 7`,
		`"sid" = 7`,
		`cast("ts" as long) >= 1000000`,
		`cast("ts" as long) < 2000000`,
		`cast("ts" as long) >= 3000000`,
		`cast("ts" as long) < 4000000`,
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("predicate %q missing %q", got, want)
		}
	}
	if got := questSeriesRewritePredicate(binding, 7, nil); got != `"sid" <> 7` {
		t.Fatalf("expected empty coverage to keep only other sids, got %q", got)
	}
}
