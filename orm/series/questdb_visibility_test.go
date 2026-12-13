package series

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
)

func TestWaitForQuestKlineCoverageVisibleBypassesCache(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(3)

	const (
		sid   = int32(777)
		start = int64(100)
		stop  = int64(200)
	)
	tq := storagetest.TestQueries(t, nil, true, poll)
	srangesCacheUpdateOn(tq, sid, "bar_crypto_15m", "15m", []srangeSpan{{StartMs: start, StopMs: stop, HasData: true}})

	queries := 0
	db := &ormtest.VisibilityDBStub{QueryX: func(_ string, _ ...interface{}) (pgx.Rows, error) {
		queries++
		if queries < 3 {
			return &ormtest.StaleCoveredRows{Idx: 0}, nil
		}
		return &ormtest.StaleCoveredRows{Idx: -1, StartMS: start, StopMS: stop}, nil
	}}
	if err := waitForQuestKlineCoverageVisible(context.Background(), storagetest.QueriesOn(tq.Store, db), sid, "15m", start, stop); err != nil {
		t.Fatal(err)
	}
	if queries != 3 {
		t.Fatalf("cache must not satisfy DB visibility wait: queries=%d", queries)
	}
}

func TestWaitForQuestKlineCoverageVisibleTimeoutIsRetryable(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)

	db := &ormtest.VisibilityDBStub{QueryX: func(_ string, _ ...interface{}) (pgx.Rows, error) {
		return &ormtest.StaleCoveredRows{Idx: 0}, nil
	}}
	err := waitForQuestKlineCoverageVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), 780, "1m", 100, 200)
	if err == nil || err.Code != core.ErrTimeout || !strings.Contains(err.Short(), "coverage not visible before timeout") {
		t.Fatalf("expected retryable coverage timeout, got %v", err)
	}
}

// An insert whose bars have an interior hole stores the hole as a known-empty span (updateKHoles): the written
// coverage is data, hole, data. The wait must accept it instead of timing out on the hole.
func TestWaitForQuestKlineCoverageVisibleAcceptsInteriorHole(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)
	const sid = int32(779)
	db := &ormtest.VisibilityDBStub{QueryX: func(sql string, _ ...interface{}) (pgx.Rows, error) {
		if strings.Contains(sql, "sranges_q") {
			return &ormtest.HoleCoverageRows{StaleCoveredRows: ormtest.StaleCoveredRows{Idx: -1},
				Spans: [][3]int64{{100, 150, 1}, {150, 170, 0}, {170, 200, 1}}}, nil
		}
		return &ormtest.BarProbeRows{StaleCoveredRows: ormtest.StaleCoveredRows{Idx: -1}, N: 0}, nil // the hole holds no bar
	}}
	if err := waitForQuestKlineCoverageVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), sid, "15m", 100, 200); err != nil {
		t.Fatalf("a recorded interior hole must count as visible coverage: %v", err)
	}
}

// A known-empty span over stored bars is the stale record the new has-data row replaces: not visible yet.
func TestWaitForQuestKlineCoverageVisibleRejectsStaleEmptySpanOverBars(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(2)
	const sid = int32(780)
	db := &ormtest.VisibilityDBStub{QueryX: func(sql string, _ ...interface{}) (pgx.Rows, error) {
		if strings.Contains(sql, "sranges_q") {
			return &ormtest.HoleCoverageRows{StaleCoveredRows: ormtest.StaleCoveredRows{Idx: -1}, Spans: [][3]int64{{100, 200, 0}}}, nil
		}
		return &ormtest.BarProbeRows{StaleCoveredRows: ormtest.StaleCoveredRows{Idx: -1}, N: 1}, nil // bars exist inside the span
	}}
	err := waitForQuestKlineCoverageVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), sid, "15m", 100, 200)
	if err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("a known-empty span over stored bars must not satisfy the wait: %v", err)
	}
}

func TestWaitForQuestSeriesCoverageVisiblePollsPersistedKnownEmptyCoverage(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(3)

	const (
		sid   = int32(778)
		start = int64(100)
		stop  = int64(200)
	)
	info := orm.NewSeriesInfo("macro", "1h", []orm.SeriesField{{Name: "value", Type: "float"}})
	tq := storagetest.TestQueries(t, nil, true, poll)
	srangesCacheUpdateOn(tq, sid, info.Binding.Table, info.TimeFrame, []srangeSpan{{StartMs: start, StopMs: stop, HasData: true}})

	queries := 0
	db := &ormtest.VisibilityDBStub{QueryX: func(_ string, _ ...interface{}) (pgx.Rows, error) {
		queries++
		if queries < 3 {
			return &ormtest.StaleCoveredRows{Idx: 0}, nil
		}
		return &ormtest.StaleCoveredRows{Idx: -1, StartMS: start, StopMS: stop, KnownEmpty: true}, nil
	}}
	if err := waitForQuestSeriesCoverageVisible(context.Background(), storagetest.QueriesOn(tq.Store, db), info, sid, start, stop); err != nil {
		t.Fatal(err)
	}
	if queries != 3 {
		t.Fatalf("cache must not satisfy series coverage visibility wait: queries=%d", queries)
	}
}

func TestWaitForQuestSeriesCoverageVisibleTimesOut(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)

	queries := 0
	db := &ormtest.VisibilityDBStub{QueryX: func(_ string, _ ...interface{}) (pgx.Rows, error) {
		queries++
		return &ormtest.StaleCoveredRows{Idx: 0}, nil
	}}
	info := orm.NewSeriesInfo("macro", "1h", []orm.SeriesField{{Name: "value", Type: "float"}})
	err := waitForQuestSeriesCoverageVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), info, 779, 100, 200)
	if err == nil || !strings.Contains(err.Short(), "coverage not visible before timeout") {
		t.Fatalf("expected series coverage timeout, got %v", err)
	}
	if queries != 1 {
		t.Fatalf("expected one deterministic visibility check before timeout, queries=%d", queries)
	}
}

func TestSeriesVisibilityWaitsOnlyForNoRows(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(4)

	info := orm.NewSeriesInfo("macro", "1m", []orm.SeriesField{{Name: "value", Type: "float"}})
	t.Run("no rows then visible", func(t *testing.T) {
		calls := 0
		db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
			calls++
			switch calls {
			case 1, 3:
				return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error { return pgx.ErrNoRows }}
			case 2:
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					*dest[0].(*int64) = 1
					*dest[1].(*int64) = 1
					return nil
				}}
			default:
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					maxTime := int64(100)
					*dest[0].(**int64) = &maxTime
					return nil
				}}
			}
		}}
		if err := waitForQuestSeriesVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), info, 7, 100); err != nil {
			t.Fatalf("wait after no rows: %v", err)
		}
		if calls != 4 {
			t.Fatalf("visibility checks = %d, want 4", calls)
		}
	})

	for _, phase := range []string{"wal", "row"} {
		t.Run("hard error/"+phase, func(t *testing.T) {
			wantErr := errors.New("connection lost")
			calls := 0
			db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
				calls++
				if phase == "row" && calls == 1 {
					return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
						*dest[0].(*int64) = 1
						*dest[1].(*int64) = 1
						return nil
					}}
				}
				return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error { return wantErr }}
			}}
			if err := waitForQuestSeriesVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), info, 7, 100); !errors.Is(err, wantErr) {
				t.Fatalf("hard visibility error = %v, want %v", err, wantErr)
			}
			wantCalls := 1
			if phase == "row" {
				wantCalls = 2
			}
			if calls != wantCalls {
				t.Fatalf("hard error retried: calls=%d want=%d", calls, wantCalls)
			}
		})
	}
}

func TestKLineSeriesVisibilityWaitsOnlyForNoRowsAndPreservesNull(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(2)

	info := NewKLineSeriesInfo("custom", "1m", []orm.SeriesField{{Name: "metric", Type: "float"}})
	row := &orm.DataRecord{Sid: 7, TimeMS: 100, Values: nil}
	calls := 0
	db := &ormtest.VisibilityDBStub{QueryRowX: func(string, ...interface{}) pgx.Row {
		calls++
		if calls == 1 {
			return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error { return pgx.ErrNoRows }}
		}
		return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
			*dest[0].(*int32) = 7
			*dest[1].(*int64) = 100
			*dest[2].(*sql.NullFloat64) = sql.NullFloat64{}
			return nil
		}}
	}}
	if err := waitForQuestKLineSeriesVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), info, row); err != nil {
		t.Fatalf("nullable visibility after no rows: %v", err)
	}
	if calls != 2 {
		t.Fatalf("visibility checks = %d, want 2", calls)
	}

	wantErr := errors.New("scan failed")
	calls = 0
	db.QueryRowX = func(string, ...interface{}) pgx.Row {
		calls++
		return ormtest.VisibilityRowStub{ScanX: func(...interface{}) error { return wantErr }}
	}
	if err := waitForQuestKLineSeriesVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), info, row); !errors.Is(err, wantErr) {
		t.Fatalf("hard visibility error = %v, want %v", err, wantErr)
	}
	if calls != 1 {
		t.Fatalf("hard error retried: calls=%d", calls)
	}
}

func TestWaitForQuestKlineWindowVisiblePolls(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(3)

	calls := 0
	db := &ormtest.VisibilityDBStub{
		QueryX: func(sql string, args ...interface{}) (pgx.Rows, error) {
			if !strings.Contains(sql, "SELECT cast(ts as long)/1000") {
				t.Fatalf("unexpected sql: %s", sql)
			}
			calls++
			if calls < 3 {
				return nil, pgx.ErrNoRows
			}
			return ormtest.NewInterfaceRows([][]any{{int64(0)}}), nil
		},
	}

	visible, err := waitForQuestKlineWindowVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), 1, "1m", 0, 60_000)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !visible {
		t.Fatal("expected visible rows")
	}
	if calls < 3 {
		t.Fatalf("expected polling, calls=%d", calls)
	}
}

func TestWaitForQuestKlineWindowVisibleTimesOut(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)

	calls := 0
	db := &ormtest.VisibilityDBStub{QueryX: func(string, ...interface{}) (pgx.Rows, error) {
		calls++
		return ormtest.NewInterfaceRows(nil), nil
	}}
	visible, err := waitForQuestKlineWindowVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), 1, "1m", 0, 60_000)
	if visible || err == nil || err.Code != core.ErrTimeout || !strings.Contains(err.Short(), "window not visible before timeout") {
		t.Fatalf("window visibility = (%v, %v), want timeout failure", visible, err)
	}
	if calls != 1 {
		t.Fatalf("expected one deterministic visibility check before timeout, calls=%d", calls)
	}
}

func TestWaitForQuestKlineVisibilityPropagatesHardQueryFailure(t *testing.T) {
	wantErr := errors.New("query connection lost")
	for _, check := range []struct {
		name string
		call func(*storage.Queries) error
	}{
		{name: "window", call: func(q *storage.Queries) error {
			_, err := waitForQuestKlineWindowVisible(context.Background(), q, 1, "1m", 0, 60_000)
			return err
		}},
		{name: "range", call: func(q *storage.Queries) error {
			_, _, err := waitForQuestKlineRangeVisible(context.Background(), q, 1, "1m", 0, 60_000)
			return err
		}},
	} {
		t.Run(check.name, func(t *testing.T) {
			calls := 0
			db := &ormtest.VisibilityDBStub{QueryX: func(string, ...interface{}) (pgx.Rows, error) {
				calls++
				return nil, wantErr
			}}
			if err := check.call(storagetest.TestQueries(t, db, true)); !errors.Is(err, wantErr) {
				t.Fatalf("visibility error = %v, want %v", err, wantErr)
			}
			if calls != 1 {
				t.Fatalf("hard query failure was retried %d times", calls)
			}
		})
	}
}

func TestWaitForQuestKlineTimestampVisiblePolls(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(3)

	calls := 0
	db := &ormtest.VisibilityDBStub{
		QueryRowX: func(sql string, args ...interface{}) pgx.Row {
			if !strings.Contains(sql, "ts = cast($2 as timestamp)") {
				t.Fatalf("unexpected sql: %s", sql)
			}
			calls++
			return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
				*dest[0].(*bool) = calls >= 3
				return nil
			}}
		},
	}

	if err := waitForQuestKlineTimestampVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), 1, "1m", 60_000); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls < 3 {
		t.Fatalf("expected polling, calls=%d", calls)
	}
}

func TestWaitForQuestKlineTimestampVisibleTimesOut(t *testing.T) {
	var gotTimeout time.Duration
	const grace = 17 * time.Second
	opts := []storage.StorageOption{
		storage.WithStorageOptions(func(o *storage.StorageOptions) { o.Visibility.GraceTimeout = grace }),
		storagetest.WithVisibilityPoll(func(_ context.Context, w qdbx.Window, check func() (bool, error)) (bool, error) {
			gotTimeout = w.Timeout
			return check()
		}),
	}

	// WAL apply is only lagging: a timeout, so callers keep their recovery marker and retry later.
	err := waitForQuestKlineTimestampVisible(context.Background(), storagetest.TestQueries(t, storagetest.KlineRowNeverVisibleDB(t, false, nil), true, opts...), 1, "1m", 60_000)
	if err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("expected visibility timeout, got %v", err)
	}
	if gotTimeout != grace {
		t.Fatalf("row wait used %v, want the kline insert grace %v", gotTimeout, grace)
	}
	// wal_tables() itself unreadable must not hide the timeout.
	err = waitForQuestKlineTimestampVisible(context.Background(), storagetest.TestQueries(t, storagetest.KlineRowNeverVisibleDB(t, false, pgx.ErrNoRows), true, opts...), 1, "1m", 60_000)
	if err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("expected visibility timeout when WAL state is unknown, got %v", err)
	}
}

func TestWaitForQuestKlineTimestampVisibleReportsSuspendedWal(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(2)

	err := waitForQuestKlineTimestampVisible(context.Background(), storagetest.TestQueries(t, storagetest.KlineRowNeverVisibleDB(t, true, nil), true, poll), 1, "1m", 60_000)
	if err == nil || err.Code != core.ErrDbReadFail {
		t.Fatalf("expected a database failure for a suspended WAL table, got %v", err)
	}
	if msg := err.Error(); !strings.Contains(msg, "suspended") || !strings.Contains(msg, "ALTER TABLE bar_crypto_1m RESUME WAL") {
		t.Fatalf("suspended WAL error is not actionable: %s", msg)
	}
}

func TestWaitForQuestKlineRangeVisibleTimeoutKeepsPending(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)

	db := &ormtest.VisibilityDBStub{
		QueryX: func(string, ...interface{}) (pgx.Rows, error) {
			return ormtest.NewInterfaceRows(nil), nil
		},
	}

	start, end, err := waitForQuestKlineRangeVisible(context.Background(), storagetest.TestQueries(t, db, true, poll), 1, "1m", 100, 200)
	if err == nil || err.Code != core.ErrTimeout || !strings.Contains(err.Short(), "range not visible before timeout") {
		t.Fatalf("expected retryable range timeout, got %v", err)
	}
	if start != 0 || end != 0 {
		t.Fatalf("expected invisible range, got start=%d end=%d", start, end)
	}
}

func TestWaitForQuestKlineRangeVisibleRequiresPendingEdges(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(2)
	symbols := catalogtest.QuestVisibilitySymbols(t, &orm.Instrument{ID: 1, Scope: "fake", Kind: orm.KindSpot, Symbol: "FAKE/USDT", Base: "FAKE", Quote: "USDT"})
	exchange := &ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{FullDay: true, NoHoliday: true}}

	calls := 0
	db := &ormtest.VisibilityDBStub{QueryX: func(_ string, _ ...interface{}) (pgx.Rows, error) {
		calls++
		if calls == 1 {
			return ormtest.NewInterfaceRows([][]any{{int64(120_000)}}), nil
		}
		return ormtest.NewInterfaceRows([][]any{{int64(60_000)}, {int64(120_000)}}), nil
	}}

	start, end, err := waitForQuestKlineRangeVisible(context.Background(), catalogtest.QuestVisibilityQueries(t, db, symbols, poll).WithExchange(exchange), 1, "1m", 60_000, 180_000)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if start != 60_000 || end != 180_000 {
		t.Fatalf("visible range = (%d, %d), want pending range", start, end)
	}
	if calls != 2 {
		t.Fatalf("expected retry after broad historical range, calls=%d", calls)
	}
}

func TestQuestKlineWindowVisibleRejectsInteriorGap(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)
	symbols := catalogtest.QuestVisibilitySymbols(t, &orm.Instrument{ID: 1, Scope: "fake", Kind: orm.KindSpot, Symbol: "FAKE/USDT", Base: "FAKE", Quote: "USDT"})
	exchange := &ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{FullDay: true, NoHoliday: true}}

	db := &ormtest.VisibilityDBStub{QueryX: func(_ string, _ ...interface{}) (pgx.Rows, error) {
		return ormtest.NewInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	visible, err := waitForQuestKlineWindowVisible(context.Background(), catalogtest.QuestVisibilityQueries(t, db, symbols, poll).WithExchange(exchange), 1, "1m", 60_000, 240_000)
	if visible || err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("interior gap visibility = (%v, %v), want timeout", visible, err)
	}
}

func TestQuestKlineWindowVisibleRejectsMissingExchangeAdapter(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(3)
	symbols := catalogtest.QuestVisibilitySymbols(t, &orm.Instrument{ID: 1, Scope: "fake", Kind: orm.KindSpot, Symbol: "FAKE/USDT", Base: "FAKE", Quote: "USDT"})

	queryCalls := 0
	db := &ormtest.VisibilityDBStub{QueryX: func(string, ...interface{}) (pgx.Rows, error) {
		queryCalls++
		return ormtest.NewInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	// The query handle has no bound adapter: a gap cannot be proven to be an
	// exchange pause, so the check fails immediately instead of polling.
	visible, err := waitForQuestKlineWindowVisible(context.Background(), catalogtest.QuestVisibilityQueries(t, db, symbols, poll), 1, "1m", 60_000, 240_000)
	if visible || err == nil || !strings.Contains(err.Error(), "requires an exchange adapter") {
		t.Fatalf("missing exchange adapter = (%v, %v), want immediate adapter error", visible, err)
	}
	if err.Code == core.ErrTimeout {
		t.Fatalf("missing exchange adapter was converted to timeout: %v", err)
	}
	if queryCalls != 1 {
		t.Fatalf("missing exchange adapter retried: query=%d", queryCalls)
	}
}

// A gap that the instrument's calendar closes (a lunch break) is not a missing row: the window is visible
// although the stored timestamps are not contiguous.
func TestQuestKlineWindowVisibleAllowsCalendarBreak(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)
	symbols := catalog.NewCatalog()
	catalogtest.TestBindCalendar(symbols, &orm.Instrument{ID: 2, Scope: "fake", Kind: orm.KindSpot, Symbol: "FAKE/USDT", Base: "FAKE", Quote: "USDT"},
		"TEST.BREAK", ormtest.TestSessionsCalendar(t, [2]int64{60_000, 120_000}, [2]int64{180_000, 240_000}))

	db := &ormtest.VisibilityDBStub{QueryX: func(string, ...interface{}) (pgx.Rows, error) {
		return ormtest.NewInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	// No exchange adapter is bound: a gap without expected bars needs no tolerated-hole size.
	visible, err := waitForQuestKlineWindowVisible(context.Background(), catalogtest.QuestVisibilityQueries(t, db, symbols, poll), 2, "1m", 60_000, 240_000)
	if err != nil || !visible {
		t.Fatalf("calendar break visibility = (%v, %v), want visible", visible, err)
	}
}

// A gap inside a session is a missing row even on a session calendar: the wait times out and the caller keeps
// its recovery marker.
func TestQuestKlineWindowVisibleRejectsInSessionGapOnSessionCalendar(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(2)
	symbols := catalog.NewCatalog()
	catalogtest.TestBindCalendar(symbols, &orm.Instrument{ID: 2, Scope: "fake", Kind: orm.KindSpot, Symbol: "FAKE/USDT", Base: "FAKE", Quote: "USDT"},
		"TEST.OPEN", ormtest.TestSessionsCalendar(t, [2]int64{60_000, 240_000}))
	exchange := &ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{Min1mHole: 0}}

	queryCalls := 0
	db := &ormtest.VisibilityDBStub{QueryX: func(string, ...interface{}) (pgx.Rows, error) {
		queryCalls++
		return ormtest.NewInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	visible, err := waitForQuestKlineWindowVisible(context.Background(), catalogtest.QuestVisibilityQueries(t, db, symbols, poll).WithExchange(exchange), 2, "1m", 60_000, 240_000)
	if visible || err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("in-session gap visibility = (%v, %v), want timeout", visible, err)
	}
	if queryCalls != 2 {
		t.Fatalf("in-session gap polled %d times, want every scripted check", queryCalls)
	}
}

// A calendar that is not loaded cannot prove a gap is non-trading time: the instrument is treated as always
// open, so the gap stays a hole (fail closed).
func TestQuestKlineWindowVisibleUnloadedCalendarFailsClosed(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)
	symbols := catalog.NewCatalog()
	symbols.Cache(&orm.Instrument{ID: 2, Scope: "fake", Kind: orm.KindSpot, Symbol: "FAKE/USDT", Base: "FAKE", Quote: "USDT", CalendarID: "TEST.MISSING"})
	exchange := &ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{Min1mHole: 0}}

	db := &ormtest.VisibilityDBStub{QueryX: func(string, ...interface{}) (pgx.Rows, error) {
		return ormtest.NewInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	visible, err := waitForQuestKlineWindowVisible(context.Background(), catalogtest.QuestVisibilityQueries(t, db, symbols, poll).WithExchange(exchange), 2, "1m", 60_000, 240_000)
	if visible || err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("unloaded calendar visibility = (%v, %v), want fail-closed timeout", visible, err)
	}
}

func TestQuestKlineWindowVisibleMissingSymbolFailsClosed(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)
	symbols := catalogtest.QuestVisibilitySymbols(t, nil)

	exchange := &ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{Min1mHole: 0}}
	db := &ormtest.VisibilityDBStub{QueryX: func(string, ...interface{}) (pgx.Rows, error) {
		return ormtest.NewInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	visible, err := waitForQuestKlineWindowVisible(context.Background(), catalogtest.QuestVisibilityQueries(t, db, symbols, poll).WithExchange(exchange), 3, "1m", 60_000, 240_000)
	if visible || err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("missing symbol visibility = (%v, %v), want fail-closed timeout", visible, err)
	}
}

func TestQuestKlineWindowVisibleUsesExplicitSymbolState(t *testing.T) {
	sid := int32(4)
	// The legacy catalog's instrument is always open, so the gap would be a hole there. Only the explicit
	// runtime catalog knows the calendar that closes it.
	legacy := catalog.NewCatalog()
	legacy.Cache(&orm.Instrument{ID: sid, Scope: "legacy", Kind: orm.KindSpot, Symbol: "LEGACY/USDT", Base: "LEGACY", Quote: "USDT"})

	explicit := catalog.NewCatalog()
	catalogtest.TestBindCalendar(explicit, &orm.Instrument{ID: sid, Scope: "explicit", Kind: orm.KindSpot, Symbol: "EXPLICIT/USDT", Base: "EXPLICIT", Quote: "USDT"},
		"TEST.BREAK", ormtest.TestSessionsCalendar(t, [2]int64{60_000, 120_000}, [2]int64{180_000, 240_000}))
	exchange := &ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{Min1mHole: 0}}

	db := &ormtest.VisibilityDBStub{QueryX: func(string, ...interface{}) (pgx.Rows, error) {
		return ormtest.NewInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	visible, err := questKlineWindowVisibleWithExSymbol(context.Background(), storagetest.TestQueries(t, db, true).WithExchange(exchange), sid, explicit.BySID(sid), "1m", 60_000, 240_000)
	if err != nil || !visible {
		t.Fatalf("explicit symbol visibility = (%v, %v), want visible", visible, err)
	}
	visible, err = questKlineWindowVisibleWithExSymbol(context.Background(), storagetest.TestQueries(t, db, true).WithExchange(exchange), sid, legacy.BySID(sid), "1m", 60_000, 240_000)
	if err != nil || visible {
		t.Fatalf("legacy symbol visibility = (%v, %v), want a hole", visible, err)
	}
}

func TestUpdatePendingInsContinuesAfterQuestVisibilityTimeout(t *testing.T) {
	poll := storagetest.QuestScriptedPoll(1)

	queryRows := 0
	db := &ormtest.VisibilityDBStub{
		QueryX: func(sql string, _ ...interface{}) (pgx.Rows, error) {
			if strings.Contains(sql, "FROM ins_kline_q") {
				queryRows++
				return ormtest.NewInterfaceRows([][]any{{int32(1), "1d", time.UnixMilli(100), int64(100), int64(200)}}), nil
			}
			if strings.Contains(sql, "SELECT cast(ts as long)/1000") {
				return ormtest.NewInterfaceRows(nil), nil
			}
			t.Fatalf("unexpected pending visibility query: %s", sql)
			return nil, nil
		},
	}

	if err := On(storagetest.TestQueries(t, db, true, poll)).UpdatePendingIns(context.Background()); err != nil {
		t.Fatalf("UpdatePendingIns returned timeout as fatal error: %v", err)
	}
	if queryRows != 1 {
		t.Fatalf("pending insert query count = %d, want 1", queryRows)
	}
}
