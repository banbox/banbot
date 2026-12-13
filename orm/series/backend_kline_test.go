package series

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
)

// both runs fn for the TimescaleDB and the QuestDB backend of a storage without a pool.
func both(t *testing.T, fn func(t *testing.T, be SeriesBackend, quest bool)) {
	t.Helper()
	for _, quest := range []bool{false, true} {
		name := "timescale"
		if quest {
			name = "questdb"
		}
		t.Run(name, func(t *testing.T) { fn(t, SeriesBackendOf(storagetest.TestStorage(t, quest)), quest) })
	}
}

func TestSeriesDialectTimeSpelling(t *testing.T) {
	both(t, func(t *testing.T, be SeriesBackend, quest bool) {
		wantCol, wantExpr, wantCond := "time", `"time"`, `"time" >= $2 AND "time" < $3`
		var wantRangeArg, wantSeriesArg any = int64(1500), int64(1500)
		wantBound, wantBoundArg := "$4", any(int64(1500))
		if quest {
			wantCol, wantExpr = "ts", `cast("ts" as long)/1000`
			wantCond = `cast("ts" as long) >= $2 AND cast("ts" as long) < $3`
			wantRangeArg = int64(1_500_000)
			wantSeriesArg = time.UnixMilli(1500).UTC()
			wantBound, wantBoundArg = "cast($4 as timestamp)", int64(1_500_000)
		}
		if got := be.BarTimeColumn(); got != wantCol {
			t.Fatalf("BarTimeColumn = %q, want %q", got, wantCol)
		}
		col := storage.QuoteIdent(wantCol)
		if got := be.TimeMSExpr(col); got != wantExpr {
			t.Fatalf("TimeMSExpr = %q, want %q", got, wantExpr)
		}
		if got := be.TimeRangeCond(col); got != wantCond {
			t.Fatalf("TimeRangeCond = %q, want %q", got, wantCond)
		}
		if got := be.TimeRangeArg(1500); got != wantRangeArg {
			t.Fatalf("TimeRangeArg = %#v, want %#v", got, wantRangeArg)
		}
		if got := be.SeriesTimeArg(1500); got != wantSeriesArg {
			t.Fatalf("SeriesTimeArg = %#v, want %#v", got, wantSeriesArg)
		}
		sqlText, arg := be.BarTimeBound(4, 1500)
		if sqlText != wantBound || arg != wantBoundArg {
			t.Fatalf("BarTimeBound = %q %#v, want %q %#v", sqlText, arg, wantBound, wantBoundArg)
		}
	})
}

func TestSeriesDialectBarTimesAndRanges(t *testing.T) {
	both(t, func(t *testing.T, be SeriesBackend, quest bool) {
		sqlText, args := be.BarTimesSQL(`"bar_crypto_1m"`, 7, 1000, 2000, 5)
		if !strings.Contains(sqlText, `"bar_crypto_1m"`) || !strings.HasSuffix(sqlText, "LIMIT 5") || len(args) != 3 || args[0] != int32(7) {
			t.Fatalf("unexpected BarTimesSQL: %s %#v", sqlText, args)
		}
		rangeSQL := be.SidTimeRangeSQL("bar_crypto_1m", " where sid in (1,2)")
		if !strings.Contains(rangeSQL, "from bar_crypto_1m where sid in (1,2)") && !strings.Contains(rangeSQL, "FROM bar_crypto_1m where sid in (1,2)") {
			t.Fatalf("unexpected SidTimeRangeSQL: %s", rangeSQL)
		}
		if quest {
			if !strings.Contains(sqlText, "cast(ts as long)/1000") || args[1] != int64(1_000_000) || args[2] != int64(2_000_000) {
				t.Fatalf("QuestDB BarTimesSQL must bound by microsecond timestamps: %s %#v", sqlText, args)
			}
			// A stop beyond the year 9999 is clamped: QuestDB rejects larger timestamps.
			_, args = be.BarTimesSQL(`"t"`, 1, 0, 1<<62, 1)
			if args[2] != barMaxTimeMS*1000 {
				t.Fatalf("unbounded stop was not clamped: %#v", args)
			}
			if !strings.Contains(rangeSQL, "cast(ts as long)/1000") {
				t.Fatalf("QuestDB SidTimeRangeSQL must project ts: %s", rangeSQL)
			}
			return
		}
		if !strings.Contains(sqlText, "SELECT time FROM") || args[1] != int64(1000) || args[2] != int64(2000) {
			t.Fatalf("TimescaleDB BarTimesSQL must bound by ms: %s %#v", sqlText, args)
		}
	})
}

func TestSeriesDialectFieldsAndLimit(t *testing.T) {
	both(t, func(t *testing.T, be SeriesBackend, quest bool) {
		wantJSON := `"j"::text`
		if quest {
			wantJSON = `"j"`
		}
		if got := be.FieldSelect(`"j"`, "json"); got != wantJSON {
			t.Fatalf("FieldSelect(json) = %q, want %q", got, wantJSON)
		}
		if got := be.FieldSelect(`"f"`, "float"); got != `"f"` {
			t.Fatalf("FieldSelect(float) = %q", got)
		}
		if be.PushLimit() == quest {
			t.Fatalf("PushLimit = %v on quest=%v", be.PushLimit(), quest)
		}
		binding := orm.SeriesBinding{Table: "t", SIDColumn: "sid", TimeColumn: "time", EndColumn: "end_ms", Fields: []orm.SeriesField{{Name: "v", Type: "float"}}}
		tail := be.SeriesUpsertTail(binding)
		if quest && tail != "" {
			t.Fatalf("QuestDB dedups by itself, got upsert tail %q", tail)
		}
		if !quest && (!strings.Contains(tail, `ON CONFLICT ("sid", "time") DO UPDATE SET`) || !strings.Contains(tail, `"end_ms" = EXCLUDED."end_ms"`)) {
			t.Fatalf("unexpected TimescaleDB upsert tail %q", tail)
		}
		missing := errors.New(`ERROR: relation "x" does not exist (SQLSTATE 42P01)`)
		if got := be.MissingTableIsEmpty(missing); got == quest {
			t.Fatalf("MissingTableIsEmpty = %v on quest=%v", got, quest)
		}
		if be.MissingTableIsEmpty(errors.New("permission denied")) {
			t.Fatal("an unrelated error must not read as an empty table")
		}
	})
}

func TestSeriesRangeSQLSharedBuilder(t *testing.T) {
	binding := orm.SeriesBinding{Table: "ext", SIDColumn: "sid", TimeColumn: "time", EndColumn: "end_ms",
		Fields: []orm.SeriesField{{Name: "n", Type: "int"}, {Name: "doc", Type: "json"}}}
	both(t, func(t *testing.T, be SeriesBackend, quest bool) {
		withEnd := seriesRangeSQL(be, binding, true, 10)
		noEnd := seriesRangeSQL(be, binding, false, 10)
		if !strings.Contains(withEnd, `"end_ms"`) || strings.Contains(noEnd, `"end_ms"`) {
			t.Fatalf("end column selection is wrong:\n%s\n%s", withEnd, noEnd)
		}
		args := seriesRangeArgs(be, 3, 1000, 2000, 10)
		if quest {
			if strings.Contains(withEnd, "LIMIT") || len(args) != 3 || args[1] != int64(1_000_000) {
				t.Fatalf("QuestDB read must not push LIMIT and bounds by microseconds: %s %#v", withEnd, args)
			}
			if !strings.Contains(withEnd, `cast("time" as long) >= $2`) {
				t.Fatalf("QuestDB filter is wrong: %s", withEnd)
			}
			return
		}
		if !strings.HasSuffix(withEnd, " LIMIT $4") || len(args) != 4 || args[3] != 10 || args[1] != int64(1000) {
			t.Fatalf("TimescaleDB read must push LIMIT: %s %#v", withEnd, args)
		}
		if !strings.Contains(withEnd, `"doc"::text`) {
			t.Fatalf("TimescaleDB must read jsonb as text: %s", withEnd)
		}
		if seriesRangeSQL(be, binding, true, 0) != strings.TrimSuffix(withEnd, " LIMIT $4") {
			t.Fatal("limit 0 must read without LIMIT")
		}
		if len(seriesRangeArgs(be, 3, 1000, 2000, 0)) != 3 {
			t.Fatal("limit 0 must not bind a limit argument")
		}
	})
}

func TestSeriesDialectDDL(t *testing.T) {
	info := &orm.SeriesInfo{Name: "x", TimeFrame: "1m", Binding: orm.SeriesBinding{Table: "ext", SIDColumn: "sid", TimeColumn: "ts", EndColumn: "end_ms",
		Fields: []orm.SeriesField{{Name: "v", Type: "float"}, {Name: "doc", Type: "json"}, {Name: "ok", Type: "bool"}}}}
	both(t, func(t *testing.T, be SeriesBackend, quest bool) {
		ddl := be.SeriesTableDDL(info)
		field := orm.SeriesField{Name: "doc", Type: "json"}
		add := be.AddColumnSQL("ext", field)
		if quest {
			for _, want := range []string{`"ts" TIMESTAMP NOT NULL`, `"v" DOUBLE`, `"doc" STRING`, "timestamp(\"ts\") PARTITION BY WEEK WAL DEDUP UPSERT KEYS(\"sid\", \"ts\")"} {
				if !strings.Contains(ddl, want) {
					t.Fatalf("QuestDB DDL is missing %q: %s", want, ddl)
				}
			}
			if !strings.HasSuffix(add, `"doc" STRING`) {
				t.Fatalf("QuestDB add column: %s", add)
			}
			return
		}
		for _, want := range []string{`"ts" BIGINT NOT NULL`, `"v" DOUBLE PRECISION`, `"doc" JSONB`, `PRIMARY KEY ("sid", "ts")`} {
			if !strings.Contains(ddl, want) {
				t.Fatalf("TimescaleDB DDL is missing %q: %s", want, ddl)
			}
		}
		if !strings.HasSuffix(add, `"doc" JSONB`) {
			t.Fatalf("TimescaleDB add column: %s", add)
		}
	})
}

func TestSeriesDialectColumnErrors(t *testing.T) {
	both(t, func(t *testing.T, be SeriesBackend, quest bool) {
		duplicate := errors.New("duplicate column [name=open_interest]")
		noop := errors.New("statement is either no-op, or ignored")
		if be.IgnoreAddColumnError(duplicate) != quest || be.IgnoreAddColumnError(noop) != quest {
			t.Fatalf("IgnoreAddColumnError(duplicate/no-op) must be %v", quest)
		}
		if be.IgnoreAddColumnError(errors.New("permission denied")) {
			t.Fatal("an unrelated add column failure must be returned")
		}
		if be.ColumnNotVisible(errors.New("permission denied")) {
			t.Fatal("an unrelated read failure is not a visibility lag")
		}
		if be.ArchiveQuestFlag() != quest {
			t.Fatalf("ArchiveQuestFlag = %v", be.ArchiveQuestFlag())
		}
		if got, want := be.SchemaTypeName("  Double "), map[bool]string{false: "double", true: "DOUBLE"}[quest]; got != want {
			t.Fatalf("SchemaTypeName = %q, want %q", got, want)
		}
	})
}

func TestTransferColumnTypeAcrossEngines(t *testing.T) {
	pg, quest := ArchiveDialect(false), ArchiveDialect(true)
	cases := []struct {
		typ      string
		from, to SeriesDialect
		want     string
	}{
		{"double precision", pg, pg, "double precision"},
		{"DOUBLE", quest, quest, "DOUBLE"},
		{"double precision", pg, quest, "DOUBLE"},
		{"bigint", pg, quest, "LONG"},
		{"text", pg, quest, "STRING"},
		{"jsonb", pg, quest, "STRING"},
		{"DOUBLE", quest, pg, "DOUBLE PRECISION"},
		{"LONG", quest, pg, "BIGINT"},
		{"STRING", quest, pg, "TEXT"},
		{"boolean", pg, quest, "BOOLEAN"},
	}
	for _, c := range cases {
		got, err := c.to.TransferColumnType(c.typ, c.from)
		if err != nil || got != c.want {
			t.Fatalf("%s %v->%v = %q, %v; want %q", c.typ, c.from.Kind(), c.to.Kind(), got, err, c.want)
		}
	}
	if _, err := pg.TransferColumnType("geohash", quest); err == nil {
		t.Fatal("an unsupported archive column type must be rejected")
	}
}

func TestSRangeSQLPerEngine(t *testing.T) {
	both(t, func(t *testing.T, be SeriesBackend, quest bool) {
		for name, sqlText := range map[string]string{
			"by sid": be.SRangesBySidSQL(), "zero": be.ZeroSRangesSQL(), "gap": be.GapTimeframesSQL(),
		} {
			if got := strings.Contains(sqlText, "sranges_q") && strings.Contains(sqlText, "LATEST BY"); got != quest {
				t.Fatalf("%s SRange SQL: versioned read = %v on quest=%v:\n%s", name, got, quest, sqlText)
			}
		}
		summary := be.SRangeSummaryFrom(ListSeriesRangeSummariesArgs{Sid: 1}, "sid = $1")
		if got := strings.Contains(summary, "LATEST BY"); got != quest {
			t.Fatalf("summary FROM versioned read = %v on quest=%v: %s", got, quest, summary)
		}
		sqlText, args := be.SRangeSidsSQL(nil)
		if len(args) != 0 || strings.Contains(sqlText, "tbl ~") {
			t.Fatalf("no tables must not filter: %s %#v", sqlText, args)
		}
	})
}

func TestBackendVisibilityWaits(t *testing.T) {
	// TimescaleDB is visible at commit: no wait touches the database.
	idle := &ormtest.VisibilityDBStub{}
	pg := storagetest.TestQueries(t, idle, false)
	ctx := context.Background()
	if err := On(pg).SeriesBackend().AwaitKlineTimestamp(ctx, pg, 1, "1m", 60_000); err != nil {
		t.Fatalf("TimescaleDB timestamp wait: %v", err)
	}
	if err := On(pg).SeriesBackend().AwaitKlineCoverage(ctx, pg, 1, "1m", 0, 60_000); err != nil {
		t.Fatalf("TimescaleDB coverage wait: %v", err)
	}
	if err := On(pg).SeriesBackend().AwaitTableWal(ctx, pg, "t", "x"); err != nil {
		t.Fatalf("TimescaleDB WAL wait: %v", err)
	}
	if err := On(pg).SeriesBackend().AwaitSeriesRows(ctx, pg, &orm.SeriesInfo{}, []*orm.DataRecord{{Sid: 1, TimeMS: 1, EndMS: 2}}); err != nil {
		t.Fatalf("TimescaleDB series wait: %v", err)
	}
	if err := On(pg).SeriesBackend().AwaitBarSeries(ctx, pg, &orm.SeriesInfo{}, orm.SeriesBinding{}, &orm.DataRecord{}); err != nil {
		t.Fatalf("TimescaleDB bar series wait: %v", err)
	}

	// QuestDB: a row that never becomes visible is a retryable timeout, not a failure.
	quest := storagetest.TestQueries(t, storagetest.KlineRowNeverVisibleDB(t, false, nil), true, storagetest.WithInstantVisibility())
	err := On(quest).SeriesBackend().AwaitKlineTimestamp(ctx, quest, 1, "1m", 60_000)
	if err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("QuestDB timestamp wait must time out retryably, got %v", err)
	}
	// A visible row ends the wait.
	visible := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error { *dest[0].(*bool) = true; return nil }}
	}}, true, storagetest.QuestScriptedPoll(1))
	if err := On(visible).SeriesBackend().AwaitKlineTimestamp(ctx, visible, 1, "1m", 60_000); err != nil {
		t.Fatalf("visible row must end the wait, got %v", err)
	}
}

func TestBackendAwaitBarColumns(t *testing.T) {
	ctx := context.Background()
	pg := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{}, false)
	if err := On(pg).SeriesBackend().AwaitBarColumns(ctx, pg, func() (bool, error) { return true, nil }, "bar_crypto_1m", 1, 1, 2); err != nil {
		t.Fatalf("stored columns must pass: %v", err)
	}
	err := On(pg).SeriesBackend().AwaitBarColumns(ctx, pg, func() (bool, error) { return false, nil }, "bar_crypto_1m", 1, 1, 2)
	if err == nil || err.Code != core.ErrDbExecFail {
		t.Fatalf("TimescaleDB columns that are not stored are an execution failure, got %v", err)
	}
	err = On(pg).SeriesBackend().AwaitBarColumns(ctx, pg, func() (bool, error) { return false, errors.New("boom") }, "bar_crypto_1m", 1, 1, 2)
	if err == nil || err.Code != core.ErrDbReadFail {
		t.Fatalf("a failed read-back is a read failure, got %v", err)
	}

	quest := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{}, true, storagetest.QuestScriptedPoll(3))
	calls := 0
	if err := On(quest).SeriesBackend().AwaitBarColumns(ctx, quest, func() (bool, error) { calls++; return calls == 3, nil }, "bar_crypto_1m", 1, 1, 2); err != nil {
		t.Fatalf("QuestDB must poll until the columns are visible: %v", err)
	}
	// Timing out leaves the update unconfirmed: a retryable timeout, never a "not written" verdict.
	err = On(quest).SeriesBackend().AwaitBarColumns(ctx, quest, func() (bool, error) { return false, nil }, "bar_crypto_1m", 1, 1, 2)
	if err == nil || err.Code != core.ErrTimeout || !strings.Contains(err.Short(), "not visible before timeout") {
		t.Fatalf("QuestDB columns that stay invisible must time out, got %v", err)
	}
}

func TestBackendInsertUnit(t *testing.T) {
	ctx := context.Background()
	quest := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{}, true)
	unit, err := On(quest).SeriesBackend().BeginInsert(ctx, quest)
	if err != nil || unit.Write != quest {
		t.Fatalf("QuestDB insert unit must write through the caller's handle: %v", err)
	}
	if err := unit.Commit(ctx); err != nil {
		t.Fatalf("QuestDB commit is a no-op: %v", err)
	}
	unit.Rollback(ctx)

	// TimescaleDB needs a transactional handle: a connection that cannot begin is reported, not ignored.
	pg := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{}, false)
	if _, err := On(pg).SeriesBackend().BeginInsert(ctx, pg); err == nil || !strings.Contains(err.Error(), "does not support transactions") {
		t.Fatalf("expected a transaction support error, got %v", err)
	}
}

func TestBackendSmallCapabilities(t *testing.T) {
	ctx := context.Background()
	both(t, func(t *testing.T, be SeriesBackend, quest bool) {
		if be.WriteCounted(true) != quest || !be.WriteCounted(false) {
			t.Fatalf("WriteCounted(failed) must be %v, WriteCounted(ok) true", quest)
		}
		if err := be.PhysicalManifestSupport(); (err != nil) != quest {
			t.Fatalf("PhysicalManifestSupport = %v on quest=%v", err, quest)
		}
		if be.SRangeWritten(nil, 1, "t", "1m") && !quest {
			t.Fatal("TimescaleDB never has unwritten-visible coverage")
		}
		if !quest {
			// every wait of the relational engine is nil without a pool
			if err := be.EnsureCompression(ctx); err == nil {
				t.Fatal("TimescaleDB compression setup needs a database pool")
			}
		} else if err := be.EnsureCompression(ctx); err != nil {
			t.Fatalf("QuestDB has no compression policy: %v", err)
		}
		repaired, err := be.RepairMissingPartition(ctx, nil, errors.New("random"), "unit-test")
		if repaired || err != nil {
			t.Fatalf("an unrelated error must not repair: %v %v", repaired, err)
		}
		if grace := be.InsertGrace(storagetest.TestQueries(t, &ormtest.VisibilityDBStub{}, quest)); (grace > 0) != quest {
			t.Fatalf("InsertGrace = %v on quest=%v", grace, quest)
		}
		sess := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{}, quest)
		got, release, err2 := be.DownloadSession(ctx, sess)
		if err2 != nil || release != nil || got.Backend().Kind() != be.Kind() {
			t.Fatalf("DownloadSession of a caller handle: %v %v", err2, release != nil)
		}
	})
}

func TestBackendDelistMS(t *testing.T) {
	quest := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{}, true)
	if got, err := On(quest).SeriesBackend().DelistMS(context.Background(), quest, 1, &orm.Instrument{DelistMs: 99}); err != nil || got != 99 {
		t.Fatalf("QuestDB reads the delisting time from the instrument: %d %v", got, err)
	}
	if got, err := On(quest).SeriesBackend().DelistMS(context.Background(), quest, 1, nil); err != nil || got != 0 {
		t.Fatalf("QuestDB without an instrument has no delisting: %d %v", got, err)
	}
}

func TestBackendHoleDetectionCovered(t *testing.T) {
	exs := &orm.Instrument{ID: 5, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	pg := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{}, false)
	if On(pg).SeriesBackend().HoleDetectionCovered(pg, exs, "1m", 0, 100) {
		t.Fatal("TimescaleDB reads are never stale: nothing is skipped")
	}
	quest := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{}, true)
	if On(quest).SeriesBackend().HoleDetectionCovered(quest, exs, "1m", 0, 100) {
		t.Fatal("an empty coverage cache covers nothing")
	}
	key := srangesCacheKey{sid: exs.ID, tbl: exs.BarTable("1m"), timeframe: "1m"}
	On(quest).sranges().replaceWindow(key, 0, 200, []srangeSpan{{StartMs: 0, StopMs: 200, HasData: true}})
	if !On(quest).SeriesBackend().HoleDetectionCovered(quest, exs, "1m", 0, 100) {
		t.Fatal("a fully cached window must skip hole detection on QuestDB")
	}
	if On(quest).SeriesBackend().HoleDetectionCovered(quest, exs, "1m", 0, 300) {
		t.Fatal("a partly cached window must still be checked")
	}
	if !On(quest).SeriesBackend().SRangeWritten(quest, exs.ID, exs.BarTable("1m"), "1m") {
		t.Fatal("cached coverage counts as written on QuestDB")
	}
}

// A pending insert whose rows stay invisible is kept for the next recovery pass on QuestDB; TimescaleDB, whose
// rows are visible at commit, only keeps jobs of unknown instruments.
func TestBackendRecoverPendingIns(t *testing.T) {
	ctx := context.Background()
	empty := &ormtest.VisibilityDBStub{QueryX: func(string, ...interface{}) (pgx.Rows, error) { return ormtest.NewInterfaceRows(nil), nil }}
	quest := storagetest.TestQueries(t, empty, true, storagetest.QuestScriptedPoll(1))
	keep, err := On(quest).SeriesBackend().RecoverPendingIns(ctx, quest, &orm.InsKline{Sid: 1, Timeframe: "1m", StartMs: 100, StopMs: 200})
	if err != nil || !keep {
		t.Fatalf("invisible QuestDB rows must keep the job: keep=%v err=%v", keep, err)
	}

	pg := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{}, false)
	keep, err = On(pg).SeriesBackend().RecoverPendingIns(ctx, pg, &orm.InsKline{Sid: 1, Timeframe: "1m", StartMs: 0, StopMs: 0})
	if err != nil || keep {
		t.Fatalf("an empty range has nothing to recover: keep=%v err=%v", keep, err)
	}
	keep, err = On(pg).SeriesBackend().RecoverPendingIns(ctx, pg, &orm.InsKline{Sid: 404, Timeframe: "1m", StartMs: 100, StopMs: 200})
	if err != nil || !keep {
		t.Fatalf("an unknown instrument must keep the job: keep=%v err=%v", keep, err)
	}
}

func TestBackendInsKlineVersion(t *testing.T) {
	pg := storagetest.TestQueries(t, &ormtest.VisibilityDBStub{}, false)
	before := time.Now().UTC().Add(-time.Second)
	ts, err := On(pg).SeriesBackend().InsKlineVersion(context.Background(), pg)
	if err != nil || ts.Before(before) || ts.After(time.Now().UTC().Add(time.Second)) {
		t.Fatalf("TimescaleDB stamps the wall clock: %v %v", ts, err)
	}
}
