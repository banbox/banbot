package orm

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type visibilityDBStub struct {
	exec     func(sql string, args ...interface{}) (pgconn.CommandTag, error)
	query    func(sql string, args ...interface{}) (pgx.Rows, error)
	queryRow func(sql string, args ...interface{}) pgx.Row
}

func (s *visibilityDBStub) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	if s.exec == nil {
		panic("unexpected Exec call")
	}
	return s.exec(sql, args...)
}

func (s *visibilityDBStub) Query(_ context.Context, sql string, args ...interface{}) (pgx.Rows, error) {
	if s.query == nil {
		panic("unexpected Query call")
	}
	return s.query(sql, args...)
}

func (s *visibilityDBStub) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	if row, ok := metadataTestQueryRow(sql); ok {
		return row
	}
	if s.queryRow == nil {
		return scriptedRow{values: []any{int64(0)}}
	}
	return s.queryRow(sql, args...)
}

func (s *visibilityDBStub) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}

type visibilityRowStub struct {
	scan func(dest ...interface{}) error
}

func (r visibilityRowStub) Scan(dest ...interface{}) error {
	return r.scan(dest...)
}

type questVisibilityExchangeStub struct {
	banexg.BanExchange
	info *banexg.ExgInfo
}

func (e *questVisibilityExchangeStub) Info() *banexg.ExgInfo {
	return e.info
}

// questVisibilitySymbols builds the symbol catalog a visibility query is bound
// to; an explicit catalog also requires explicit K-line options.
func questVisibilitySymbols(t *testing.T, exs *Instrument) *Catalog {
	t.Helper()
	state := NewCatalog()
	if exs != nil {
		state.Cache(exs)
	}
	return state
}

func questVisibilityQueries(t *testing.T, db DBTX, symbols *Catalog, opts ...StorageOption) *Queries {
	t.Helper()
	return testQueries(t, db, true, opts...).WithSeriesCatalog(symbols)
}

// questScriptedPoll replaces the visibility polling loop by at most checks evaluations without sleeping; a check
// that never holds ends in a timeout.
func questScriptedPoll(checks int) StorageOption {
	return withVisibilityPoll(func(_ context.Context, _ qdbx.Window, check func() (bool, error)) (bool, error) {
		for i := 0; i < checks; i++ {
			ok, err := check()
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	})
}

type rewriteExecStub struct {
	exec func(context.Context, string, ...interface{}) (pgconn.CommandTag, error)
}

func (s *rewriteExecStub) Exec(ctx context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	return s.exec(ctx, sql, args...)
}

// questTestFingerprint is the fingerprint qdbx reports for a table with the given schema and rows: it captures a
// scripted table through the public snapshot API.
func questTestFingerprint(columns []qdbx.Column, rows [][]any) [sha256.Size]byte {
	columnRows := make([][]any, len(columns))
	for i, c := range columns {
		columnRows[i] = []any{c.Name, c.Type, c.Indexed, c.IndexBlockCapacity, c.SymbolCached, c.SymbolCapacity, c.Designated, c.UpsertKey, c.IndexType, c.IndexInclude}
	}
	db := &visibilityDBStub{query: func(sql string, _ ...interface{}) (pgx.Rows, error) {
		switch {
		case strings.Contains(sql, "table_columns"):
			return newInterfaceRows(columnRows), nil
		case strings.Contains(sql, "count(*)"):
			return newInterfaceRows([][]any{{int32(0), int64(len(rows))}}), nil
		}
		return newInterfaceRows(rows), nil
	}}
	snapshot, err := qdbx.CaptureTableSnapshot(context.Background(), db, "fingerprint_probe", columns[0].Name, "")
	if err != nil {
		panic(err)
	}
	return snapshot.Fingerprint
}

func TestAddSymbolsQuestVisibilityTimeoutKeepsPendingIdentity(t *testing.T) {
	poll := questScriptedPoll(1)
	dataDir := t.TempDir()
	allocator := NewSIDAllocatorForStorage("test:"+t.Name(), t.TempDir())
	cleanupSharedSIDReservations(t, allocator)
	state := NewCatalogWithAllocator(allocator)
	state.SetMaxSID(41)
	if err := BindExSymbolRecoveryDir(state, dataDir); err != nil {
		t.Fatal(err)
	}

	var insertArgs []interface{}
	db := &visibilityDBStub{
		exec: func(_ string, args ...interface{}) (pgconn.CommandTag, error) {
			insertArgs = append([]interface{}{}, args...)
			return pgconn.NewCommandTag("INSERT 0 1"), nil
		},
		queryRow: func(sql string, args ...interface{}) pgx.Row {
			switch {
			case strings.Contains(sql, "SELECT max(sid) FROM instrument_q"):
				return visibilityRowStub{scan: func(dest ...interface{}) error {
					var maxVal *int32
					*dest[0].(**int32) = maxVal
					return nil
				}}
			case strings.Contains(sql, "LATEST BY sid"):
				return visibilityRowStub{scan: func(dest ...interface{}) error {
					return pgx.ErrNoRows
				}}
			default:
				t.Fatalf("unexpected sql: %s", sql)
				return visibilityRowStub{scan: func(dest ...interface{}) error { return nil }}
			}
		},
	}

	n, err := testQueries(t, db, true, poll).WithCatalog(state).AddInstruments(context.Background(), []*Instrument{{
		Scope:  "binance",
		Kind:   KindSpot,
		Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
		Combined: true,
		ListMs:   123,
		DelistMs: 456,
	}})
	var timeoutErr *errs.Error
	if err == nil || !errors.As(err, &timeoutErr) || timeoutErr.Code != core.ErrTimeout ||
		!strings.Contains(timeoutErr.Short(), "instrument rows not visible before timeout") {
		t.Fatalf("AddSymbols timeout = %v, want retryable visibility timeout", err)
	}
	if n != 1 {
		t.Fatalf("expected one inserted row, got %d", n)
	}
	if len(insertArgs) != 37 {
		t.Fatalf("expected full metadata insert args, got %d", len(insertArgs))
	}
	if written := instrumentFromArgs(insertArgs); written.ID != 42 || written.Key() != "binance:BTC/USDT" || !written.Combined ||
		written.ListMs != 123 || written.DelistMs != 456 || written.Base != "BTC" || written.Quote != "USDT" || insertArgs[36] != false {
		t.Fatalf("inserted version = %+v deleted=%v", written, insertArgs[36])
	}

	if got := state.Get("binance", "BTC/USDT"); got != nil {
		t.Fatalf("unconfirmed WAL row was cached: %+v", got)
	}
	key := instrumentKey("binance", "BTC/USDT")
	if got := allocator.reservedSID(key); got != 0 {
		t.Fatalf("unconfirmed WAL row became confirmed reservation: %d", got)
	}
	if got := allocator.pendingSID(key); got != 42 {
		t.Fatalf("pending WAL reservation = %d, want 42", got)
	}
	sibling := NewCatalogWithAllocator(allocator)
	target := &Instrument{Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	if resolved, resolveErr := resolveEnsuredSymbol(allocator, sibling, target); resolveErr != nil || resolved != nil {
		t.Fatalf("shared allocator exposed unconfirmed identity: resolved=%+v target=%+v", resolved, target)
	}
	markers, err := filepath.Glob(filepath.Join(dataDir, "recovery", "exsymbol-*.pending.json"))
	if err != nil {
		t.Fatalf("find recovery markers: %v", err)
	}
	if len(markers) != 1 {
		t.Fatalf("visibility timeout must retain one recovery marker, got %v", markers)
	}
}

func TestWaitForQuestKlineCoverageVisibleBypassesCache(t *testing.T) {
	poll := questScriptedPoll(3)

	const (
		sid   = int32(777)
		start = int64(100)
		stop  = int64(200)
	)
	srangesCacheUpdate(sid, "bar_crypto_15m", "15m", []srangeSpan{{StartMs: start, StopMs: stop, HasData: true}})
	defer srangesCacheDel(sid, "bar_crypto_15m", "15m")

	queries := 0
	db := &visibilityDBStub{query: func(_ string, _ ...interface{}) (pgx.Rows, error) {
		queries++
		if queries < 3 {
			return &staleCoveredRows{idx: 0}, nil
		}
		return &staleCoveredRows{idx: -1, startMS: start, stopMS: stop}, nil
	}}
	if err := waitForQuestKlineCoverageVisible(context.Background(), testQueries(t, db, true, poll), sid, "15m", start, stop); err != nil {
		t.Fatal(err)
	}
	if queries != 3 {
		t.Fatalf("cache must not satisfy DB visibility wait: queries=%d", queries)
	}
}

func TestWaitForQuestKlineCoverageVisibleTimeoutIsRetryable(t *testing.T) {
	poll := questScriptedPoll(1)

	db := &visibilityDBStub{query: func(_ string, _ ...interface{}) (pgx.Rows, error) {
		return &staleCoveredRows{idx: 0}, nil
	}}
	err := waitForQuestKlineCoverageVisible(context.Background(), testQueries(t, db, true, poll), 780, "1m", 100, 200)
	if err == nil || err.Code != core.ErrTimeout || !strings.Contains(err.Short(), "coverage not visible before timeout") {
		t.Fatalf("expected retryable coverage timeout, got %v", err)
	}
}

// holeCoverageRows serves the rows of a sranges_q query: [start, stop, has_data, ts] per span.
type holeCoverageRows struct {
	staleCoveredRows
	spans [][3]int64 // start, stop, has_data (1/0)
}

func (r *holeCoverageRows) Next() bool {
	r.idx++
	return r.idx < len(r.spans)
}

func (r *holeCoverageRows) Scan(dest ...any) error {
	span := r.spans[r.idx]
	*(dest[0].(*int64)) = span[0]
	*(dest[1].(*int64)) = span[1]
	*(dest[2].(*bool)) = span[2] == 1
	return nil
}

// barProbeRows serves the existence probe of the bar table: n rows of one bar time.
type barProbeRows struct {
	staleCoveredRows
	n int
}

func (r *barProbeRows) Next() bool {
	r.idx++
	return r.idx < r.n
}

func (r *barProbeRows) Scan(dest ...any) error {
	*(dest[0].(*int64)) = 100
	return nil
}

// An insert whose bars have an interior hole stores the hole as a known-empty span (updateKHoles): the written
// coverage is data, hole, data. The wait must accept it instead of timing out on the hole.
func TestWaitForQuestKlineCoverageVisibleAcceptsInteriorHole(t *testing.T) {
	poll := questScriptedPoll(1)
	const sid = int32(779)
	db := &visibilityDBStub{query: func(sql string, _ ...interface{}) (pgx.Rows, error) {
		if strings.Contains(sql, "sranges_q") {
			return &holeCoverageRows{staleCoveredRows: staleCoveredRows{idx: -1},
				spans: [][3]int64{{100, 150, 1}, {150, 170, 0}, {170, 200, 1}}}, nil
		}
		return &barProbeRows{staleCoveredRows: staleCoveredRows{idx: -1}, n: 0}, nil // the hole holds no bar
	}}
	if err := waitForQuestKlineCoverageVisible(context.Background(), testQueries(t, db, true, poll), sid, "15m", 100, 200); err != nil {
		t.Fatalf("a recorded interior hole must count as visible coverage: %v", err)
	}
}

// A known-empty span over stored bars is the stale record the new has-data row replaces: not visible yet.
func TestWaitForQuestKlineCoverageVisibleRejectsStaleEmptySpanOverBars(t *testing.T) {
	poll := questScriptedPoll(2)
	const sid = int32(780)
	db := &visibilityDBStub{query: func(sql string, _ ...interface{}) (pgx.Rows, error) {
		if strings.Contains(sql, "sranges_q") {
			return &holeCoverageRows{staleCoveredRows: staleCoveredRows{idx: -1}, spans: [][3]int64{{100, 200, 0}}}, nil
		}
		return &barProbeRows{staleCoveredRows: staleCoveredRows{idx: -1}, n: 1}, nil // bars exist inside the span
	}}
	err := waitForQuestKlineCoverageVisible(context.Background(), testQueries(t, db, true, poll), sid, "15m", 100, 200)
	if err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("a known-empty span over stored bars must not satisfy the wait: %v", err)
	}
}

func TestWaitForQuestSeriesCoverageVisiblePollsPersistedKnownEmptyCoverage(t *testing.T) {
	poll := questScriptedPoll(3)

	const (
		sid   = int32(778)
		start = int64(100)
		stop  = int64(200)
	)
	info := NewSeriesInfo("macro", "1h", []SeriesField{{Name: "value", Type: "float"}})
	srangesCacheUpdate(sid, info.Binding.Table, info.TimeFrame, []srangeSpan{{StartMs: start, StopMs: stop, HasData: true}})
	defer srangesCacheDel(sid, info.Binding.Table, info.TimeFrame)

	queries := 0
	db := &visibilityDBStub{query: func(_ string, _ ...interface{}) (pgx.Rows, error) {
		queries++
		if queries < 3 {
			return &staleCoveredRows{idx: 0}, nil
		}
		return &staleCoveredRows{idx: -1, startMS: start, stopMS: stop, knownEmpty: true}, nil
	}}
	if err := waitForQuestSeriesCoverageVisible(context.Background(), testQueries(t, db, true, poll), info, sid, start, stop); err != nil {
		t.Fatal(err)
	}
	if queries != 3 {
		t.Fatalf("cache must not satisfy series coverage visibility wait: queries=%d", queries)
	}
}

func TestWaitForQuestSeriesCoverageVisibleTimesOut(t *testing.T) {
	poll := questScriptedPoll(1)

	queries := 0
	db := &visibilityDBStub{query: func(_ string, _ ...interface{}) (pgx.Rows, error) {
		queries++
		return &staleCoveredRows{idx: 0}, nil
	}}
	info := NewSeriesInfo("macro", "1h", []SeriesField{{Name: "value", Type: "float"}})
	err := waitForQuestSeriesCoverageVisible(context.Background(), testQueries(t, db, true, poll), info, 779, 100, 200)
	if err == nil || !strings.Contains(err.Short(), "coverage not visible before timeout") {
		t.Fatalf("expected series coverage timeout, got %v", err)
	}
	if queries != 1 {
		t.Fatalf("expected one deterministic visibility check before timeout, queries=%d", queries)
	}
}

func TestWaitForQuestExsymbolVisiblePollsUntilRowVisible(t *testing.T) {
	poll := questScriptedPoll(3)

	calls := 0
	db := &visibilityDBStub{
		queryRow: func(sql string, args ...interface{}) pgx.Row {
			calls++
			if calls < 3 {
				return visibilityRowStub{scan: func(dest ...interface{}) error {
					return pgx.ErrNoRows
				}}
			}
			return instrumentFakeRow(&Instrument{ID: 7, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT"})
		},
	}

	item, err := waitForQuestInstrumentVisible(context.Background(), testQueries(t, db, true, poll), 7)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if item == nil || item.ID != 7 || item.Symbol != "BTC/USDT" {
		t.Fatalf("unexpected item: %+v", item)
	}
	if calls < 3 {
		t.Fatalf("expected polling, calls=%d", calls)
	}
}

func TestQuestExsymbolVisibilityPropagatesHardQueryFailure(t *testing.T) {
	checks := []struct {
		name string
		call func(*Queries) error
	}{
		{name: "batch", call: func(q *Queries) error {
			_, err := questInstrumentsVisible(context.Background(), q, []exSymbolRecoveryRow{{
				Instrument: Instrument{ID: 7, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT"},
			}})
			return err
		}},
		{name: "single", call: func(q *Queries) error {
			_, err := waitForQuestInstrumentVisible(context.Background(), q, 7)
			return err
		}},
	}
	failures := []struct {
		name string
		err  error
	}{
		{name: "connection", err: errors.New("connection lost")},
		{name: "syntax", err: &pgconn.PgError{Code: "42601", Message: "syntax error"}},
		{name: "permission", err: &pgconn.PgError{Code: "42501", Message: "permission denied"}},
	}
	for _, check := range checks {
		for _, failure := range failures {
			t.Run(check.name+"/"+failure.name, func(t *testing.T) {
				calls := 0
				db := &visibilityDBStub{queryRow: func(string, ...interface{}) pgx.Row {
					calls++
					return visibilityRowStub{scan: func(...interface{}) error { return failure.err }}
				}}
				if err := check.call(testQueries(t, db, true)); !errors.Is(err, failure.err) {
					t.Fatalf("visibility error = %v, want hard error", err)
				}
				if calls != 1 {
					t.Fatalf("hard query failure was retried %d times", calls)
				}
			})
		}
	}
}

func TestQuestExsymbolsVisibleWaitsForExpectedRow(t *testing.T) {
	poll := questScriptedPoll(3)

	expected := exSymbolRecoveryRow{Instrument: Instrument{ID: 7, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT"}}
	calls := 0
	db := &visibilityDBStub{queryRow: func(string, ...interface{}) pgx.Row {
		calls++
		row := expected
		if calls < 3 {
			row.Symbol = "ETH/USDT"
		}
		return exSymbolRecoveryDBRow(row, nil)
	}}

	visible, err := questInstrumentsVisible(context.Background(), testQueries(t, db, true, poll), []exSymbolRecoveryRow{expected})
	if err != nil || !visible {
		t.Fatalf("visibility = (%v, %v), want confirmed expected row", visible, err)
	}
	if calls != 3 {
		t.Fatalf("mismatched row should remain unconfirmed, calls=%d", calls)
	}
}

func TestSeriesVisibilityWaitsOnlyForNoRows(t *testing.T) {
	poll := questScriptedPoll(4)

	info := NewSeriesInfo("macro", "1m", []SeriesField{{Name: "value", Type: "float"}})
	t.Run("no rows then visible", func(t *testing.T) {
		calls := 0
		db := &visibilityDBStub{queryRow: func(string, ...interface{}) pgx.Row {
			calls++
			switch calls {
			case 1, 3:
				return visibilityRowStub{scan: func(...interface{}) error { return pgx.ErrNoRows }}
			case 2:
				return visibilityRowStub{scan: func(dest ...interface{}) error {
					*dest[0].(*int64) = 1
					*dest[1].(*int64) = 1
					return nil
				}}
			default:
				return visibilityRowStub{scan: func(dest ...interface{}) error {
					maxTime := int64(100)
					*dest[0].(**int64) = &maxTime
					return nil
				}}
			}
		}}
		if err := waitForQuestSeriesVisible(context.Background(), testQueries(t, db, true, poll), info, 7, 100); err != nil {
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
			db := &visibilityDBStub{queryRow: func(string, ...interface{}) pgx.Row {
				calls++
				if phase == "row" && calls == 1 {
					return visibilityRowStub{scan: func(dest ...interface{}) error {
						*dest[0].(*int64) = 1
						*dest[1].(*int64) = 1
						return nil
					}}
				}
				return visibilityRowStub{scan: func(...interface{}) error { return wantErr }}
			}}
			if err := waitForQuestSeriesVisible(context.Background(), testQueries(t, db, true, poll), info, 7, 100); !errors.Is(err, wantErr) {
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
	poll := questScriptedPoll(2)

	info := NewKLineSeriesInfo("custom", "1m", []SeriesField{{Name: "metric", Type: "float"}})
	row := &DataRecord{Sid: 7, TimeMS: 100, Values: nil}
	calls := 0
	db := &visibilityDBStub{queryRow: func(string, ...interface{}) pgx.Row {
		calls++
		if calls == 1 {
			return visibilityRowStub{scan: func(...interface{}) error { return pgx.ErrNoRows }}
		}
		return visibilityRowStub{scan: func(dest ...interface{}) error {
			*dest[0].(*int32) = 7
			*dest[1].(*int64) = 100
			*dest[2].(*sql.NullFloat64) = sql.NullFloat64{}
			return nil
		}}
	}}
	if err := waitForQuestKLineSeriesVisible(context.Background(), testQueries(t, db, true, poll), info, row); err != nil {
		t.Fatalf("nullable visibility after no rows: %v", err)
	}
	if calls != 2 {
		t.Fatalf("visibility checks = %d, want 2", calls)
	}

	wantErr := errors.New("scan failed")
	calls = 0
	db.queryRow = func(string, ...interface{}) pgx.Row {
		calls++
		return visibilityRowStub{scan: func(...interface{}) error { return wantErr }}
	}
	if err := waitForQuestKLineSeriesVisible(context.Background(), testQueries(t, db, true, poll), info, row); !errors.Is(err, wantErr) {
		t.Fatalf("hard visibility error = %v, want %v", err, wantErr)
	}
	if calls != 1 {
		t.Fatalf("hard error retried: calls=%d", calls)
	}
}

func TestWaitForQuestKlineWindowVisiblePolls(t *testing.T) {
	poll := questScriptedPoll(3)

	calls := 0
	db := &visibilityDBStub{
		query: func(sql string, args ...interface{}) (pgx.Rows, error) {
			if !strings.Contains(sql, "SELECT cast(ts as long)/1000") {
				t.Fatalf("unexpected sql: %s", sql)
			}
			calls++
			if calls < 3 {
				return nil, pgx.ErrNoRows
			}
			return newInterfaceRows([][]any{{int64(0)}}), nil
		},
	}

	visible, err := waitForQuestKlineWindowVisible(context.Background(), testQueries(t, db, true, poll), 1, "1m", 0, 60_000)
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
	poll := questScriptedPoll(1)

	calls := 0
	db := &visibilityDBStub{query: func(string, ...interface{}) (pgx.Rows, error) {
		calls++
		return newInterfaceRows(nil), nil
	}}
	visible, err := waitForQuestKlineWindowVisible(context.Background(), testQueries(t, db, true, poll), 1, "1m", 0, 60_000)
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
		call func(*Queries) error
	}{
		{name: "window", call: func(q *Queries) error {
			_, err := waitForQuestKlineWindowVisible(context.Background(), q, 1, "1m", 0, 60_000)
			return err
		}},
		{name: "range", call: func(q *Queries) error {
			_, _, err := waitForQuestKlineRangeVisible(context.Background(), q, 1, "1m", 0, 60_000)
			return err
		}},
	} {
		t.Run(check.name, func(t *testing.T) {
			calls := 0
			db := &visibilityDBStub{query: func(string, ...interface{}) (pgx.Rows, error) {
				calls++
				return nil, wantErr
			}}
			if err := check.call(testQueries(t, db, true)); !errors.Is(err, wantErr) {
				t.Fatalf("visibility error = %v, want %v", err, wantErr)
			}
			if calls != 1 {
				t.Fatalf("hard query failure was retried %d times", calls)
			}
		})
	}
}

func TestWaitForQuestKlineTimestampVisiblePolls(t *testing.T) {
	poll := questScriptedPoll(3)

	calls := 0
	db := &visibilityDBStub{
		queryRow: func(sql string, args ...interface{}) pgx.Row {
			if !strings.Contains(sql, "ts = cast($2 as timestamp)") {
				t.Fatalf("unexpected sql: %s", sql)
			}
			calls++
			return visibilityRowStub{scan: func(dest ...interface{}) error {
				*dest[0].(*bool) = calls >= 3
				return nil
			}}
		},
	}

	if err := waitForQuestKlineTimestampVisible(context.Background(), testQueries(t, db, true, poll), 1, "1m", 60_000); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls < 3 {
		t.Fatalf("expected polling, calls=%d", calls)
	}
}

// klineRowNeverVisibleDB answers the row probe with "not visible" and the
// wal_tables() probe with the given state.
func klineRowNeverVisibleDB(t *testing.T, suspended bool, walErr error) DBTX {
	t.Helper()
	return walProbeDB{&visibilityDBStub{
		queryRow: func(sql string, args ...interface{}) pgx.Row {
			if strings.Contains(sql, "wal_tables()") {
				if len(args) != 1 || args[0] != "bar_crypto_1m" {
					t.Fatalf("unexpected wal_tables args: %v", args)
				}
				return visibilityRowStub{scan: func(dest ...interface{}) error {
					if walErr != nil {
						return walErr
					}
					*dest[0].(*int64) = 9
					*dest[1].(*int64) = 4
					*dest[2].(*bool) = suspended
					return nil
				}}
			}
			return visibilityRowStub{scan: func(dest ...interface{}) error {
				*dest[0].(*bool) = false
				return nil
			}}
		},
	}}
}

// walProbeDB lets a test script wal_tables() itself; visibilityDBStub answers it
// with a healthy table before the scripted queryRow is consulted.
type walProbeDB struct{ *visibilityDBStub }

func (s walProbeDB) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	return s.queryRow(sql, args...)
}

func TestWaitForQuestKlineTimestampVisibleTimesOut(t *testing.T) {
	var gotTimeout time.Duration
	const grace = 17 * time.Second
	opts := []StorageOption{
		WithStorageOptions(func(o *StorageOptions) { o.Visibility.GraceTimeout = grace }),
		withVisibilityPoll(func(_ context.Context, w qdbx.Window, check func() (bool, error)) (bool, error) {
			gotTimeout = w.Timeout
			return check()
		}),
	}

	// WAL apply is only lagging: a timeout, so callers keep their recovery marker and retry later.
	err := waitForQuestKlineTimestampVisible(context.Background(), testQueries(t, klineRowNeverVisibleDB(t, false, nil), true, opts...), 1, "1m", 60_000)
	if err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("expected visibility timeout, got %v", err)
	}
	if gotTimeout != grace {
		t.Fatalf("row wait used %v, want the kline insert grace %v", gotTimeout, grace)
	}
	// wal_tables() itself unreadable must not hide the timeout.
	err = waitForQuestKlineTimestampVisible(context.Background(), testQueries(t, klineRowNeverVisibleDB(t, false, pgx.ErrNoRows), true, opts...), 1, "1m", 60_000)
	if err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("expected visibility timeout when WAL state is unknown, got %v", err)
	}
}

func TestWaitForQuestKlineTimestampVisibleReportsSuspendedWal(t *testing.T) {
	poll := questScriptedPoll(2)

	err := waitForQuestKlineTimestampVisible(context.Background(), testQueries(t, klineRowNeverVisibleDB(t, true, nil), true, poll), 1, "1m", 60_000)
	if err == nil || err.Code != core.ErrDbReadFail {
		t.Fatalf("expected a database failure for a suspended WAL table, got %v", err)
	}
	if msg := err.Error(); !strings.Contains(msg, "suspended") || !strings.Contains(msg, "ALTER TABLE bar_crypto_1m RESUME WAL") {
		t.Fatalf("suspended WAL error is not actionable: %s", msg)
	}
}

func TestWaitForQuestExsymbolTimestampVisibleNormalizesToMicroseconds(t *testing.T) {
	poll := questScriptedPoll(1)

	want := time.Date(2026, time.May, 27, 0, 56, 2, 336_789_123, time.UTC)
	db := &visibilityDBStub{
		queryRow: func(sql string, args ...interface{}) pgx.Row {
			return visibilityRowStub{scan: func(dest ...interface{}) error {
				maxTS := qdbx.NormalizeTimestamp(want)
				*dest[0].(**time.Time) = &maxTS
				return nil
			}}
		},
	}

	if err := waitForQuestInstrumentTimestampVisible(context.Background(), testQueries(t, db, true, poll), 1337, want); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestWaitForQuestCalendarVersionVisibleNormalizesToMicroseconds(t *testing.T) {
	poll := questScriptedPoll(1)

	want := time.Date(2026, time.May, 27, 17, 4, 23, 129_654_321, time.UTC)
	db := &visibilityDBStub{
		queryRow: func(sql string, args ...interface{}) pgx.Row {
			return visibilityRowStub{scan: func(dest ...interface{}) error {
				maxTS := qdbx.NormalizeTimestamp(want)
				*dest[0].(**time.Time) = &maxTS
				return nil
			}}
		},
	}

	if err := awaitCalendarVersion(t, testQueries(t, db, true, poll), want); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestWaitForQuestCalendarVersionVisibleTimeoutIsRetryable(t *testing.T) {
	poll := questScriptedPoll(2)
	db := &visibilityDBStub{
		queryRow: func(string, ...interface{}) pgx.Row {
			return visibilityRowStub{scan: func(dest ...interface{}) error {
				*dest[0].(**time.Time) = nil
				return nil
			}}
		},
	}

	err := awaitCalendarVersion(t, testQueries(t, db, true, poll), time.Unix(0, 0))
	var typedErr *errs.Error
	if !errors.As(err, &typedErr) || typedErr.Code != core.ErrDbReadFail ||
		!strings.Contains(typedErr.Short(), "calendar_day_q calendar_id=XSHG") {
		t.Fatalf("calendar visibility timeout = %v, want retryable timeout with table identity", err)
	}
}

func TestWaitForQuestKlineRangeVisibleTimeoutKeepsPending(t *testing.T) {
	poll := questScriptedPoll(1)

	db := &visibilityDBStub{
		query: func(string, ...interface{}) (pgx.Rows, error) {
			return newInterfaceRows(nil), nil
		},
	}

	start, end, err := waitForQuestKlineRangeVisible(context.Background(), testQueries(t, db, true, poll), 1, "1m", 100, 200)
	if err == nil || err.Code != core.ErrTimeout || !strings.Contains(err.Short(), "range not visible before timeout") {
		t.Fatalf("expected retryable range timeout, got %v", err)
	}
	if start != 0 || end != 0 {
		t.Fatalf("expected invisible range, got start=%d end=%d", start, end)
	}
}

func TestWaitForQuestKlineRangeVisibleRequiresPendingEdges(t *testing.T) {
	poll := questScriptedPoll(2)
	symbols := questVisibilitySymbols(t, &Instrument{ID: 1, Scope: "fake", Kind: KindSpot, Symbol: "FAKE/USDT", Base: "FAKE", Quote: "USDT"})
	exchange := &questVisibilityExchangeStub{info: &banexg.ExgInfo{FullDay: true, NoHoliday: true}}

	calls := 0
	db := &visibilityDBStub{query: func(_ string, _ ...interface{}) (pgx.Rows, error) {
		calls++
		if calls == 1 {
			return newInterfaceRows([][]any{{int64(120_000)}}), nil
		}
		return newInterfaceRows([][]any{{int64(60_000)}, {int64(120_000)}}), nil
	}}

	start, end, err := waitForQuestKlineRangeVisible(context.Background(), questVisibilityQueries(t, db, symbols, poll).WithExchange(exchange), 1, "1m", 60_000, 180_000)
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
	poll := questScriptedPoll(1)
	symbols := questVisibilitySymbols(t, &Instrument{ID: 1, Scope: "fake", Kind: KindSpot, Symbol: "FAKE/USDT", Base: "FAKE", Quote: "USDT"})
	exchange := &questVisibilityExchangeStub{info: &banexg.ExgInfo{FullDay: true, NoHoliday: true}}

	db := &visibilityDBStub{query: func(_ string, _ ...interface{}) (pgx.Rows, error) {
		return newInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	visible, err := waitForQuestKlineWindowVisible(context.Background(), questVisibilityQueries(t, db, symbols, poll).WithExchange(exchange), 1, "1m", 60_000, 240_000)
	if visible || err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("interior gap visibility = (%v, %v), want timeout", visible, err)
	}
}

func TestQuestKlineWindowVisibleRejectsMissingExchangeAdapter(t *testing.T) {
	poll := questScriptedPoll(3)
	symbols := questVisibilitySymbols(t, &Instrument{ID: 1, Scope: "fake", Kind: KindSpot, Symbol: "FAKE/USDT", Base: "FAKE", Quote: "USDT"})

	queryCalls := 0
	db := &visibilityDBStub{query: func(string, ...interface{}) (pgx.Rows, error) {
		queryCalls++
		return newInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	// The query handle has no bound adapter: a gap cannot be proven to be an
	// exchange pause, so the check fails immediately instead of polling.
	visible, err := waitForQuestKlineWindowVisible(context.Background(), questVisibilityQueries(t, db, symbols, poll), 1, "1m", 60_000, 240_000)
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
	poll := questScriptedPoll(1)
	symbols := NewCatalog()
	testBindCalendar(symbols, &Instrument{ID: 2, Scope: "fake", Kind: KindSpot, Symbol: "FAKE/USDT", Base: "FAKE", Quote: "USDT"},
		"TEST.BREAK", testSessionsCalendar(t, [2]int64{60_000, 120_000}, [2]int64{180_000, 240_000}))

	db := &visibilityDBStub{query: func(string, ...interface{}) (pgx.Rows, error) {
		return newInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	// No exchange adapter is bound: a gap without expected bars needs no tolerated-hole size.
	visible, err := waitForQuestKlineWindowVisible(context.Background(), questVisibilityQueries(t, db, symbols, poll), 2, "1m", 60_000, 240_000)
	if err != nil || !visible {
		t.Fatalf("calendar break visibility = (%v, %v), want visible", visible, err)
	}
}

// A gap inside a session is a missing row even on a session calendar: the wait times out and the caller keeps
// its recovery marker.
func TestQuestKlineWindowVisibleRejectsInSessionGapOnSessionCalendar(t *testing.T) {
	poll := questScriptedPoll(2)
	symbols := NewCatalog()
	testBindCalendar(symbols, &Instrument{ID: 2, Scope: "fake", Kind: KindSpot, Symbol: "FAKE/USDT", Base: "FAKE", Quote: "USDT"},
		"TEST.OPEN", testSessionsCalendar(t, [2]int64{60_000, 240_000}))
	exchange := &questVisibilityExchangeStub{info: &banexg.ExgInfo{Min1mHole: 0}}

	queryCalls := 0
	db := &visibilityDBStub{query: func(string, ...interface{}) (pgx.Rows, error) {
		queryCalls++
		return newInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	visible, err := waitForQuestKlineWindowVisible(context.Background(), questVisibilityQueries(t, db, symbols, poll).WithExchange(exchange), 2, "1m", 60_000, 240_000)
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
	poll := questScriptedPoll(1)
	symbols := NewCatalog()
	symbols.Cache(&Instrument{ID: 2, Scope: "fake", Kind: KindSpot, Symbol: "FAKE/USDT", Base: "FAKE", Quote: "USDT", CalendarID: "TEST.MISSING"})
	exchange := &questVisibilityExchangeStub{info: &banexg.ExgInfo{Min1mHole: 0}}

	db := &visibilityDBStub{query: func(string, ...interface{}) (pgx.Rows, error) {
		return newInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	visible, err := waitForQuestKlineWindowVisible(context.Background(), questVisibilityQueries(t, db, symbols, poll).WithExchange(exchange), 2, "1m", 60_000, 240_000)
	if visible || err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("unloaded calendar visibility = (%v, %v), want fail-closed timeout", visible, err)
	}
}

func TestQuestKlineWindowVisibleMissingSymbolFailsClosed(t *testing.T) {
	poll := questScriptedPoll(1)
	symbols := questVisibilitySymbols(t, nil)

	exchange := &questVisibilityExchangeStub{info: &banexg.ExgInfo{Min1mHole: 0}}
	db := &visibilityDBStub{query: func(string, ...interface{}) (pgx.Rows, error) {
		return newInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	visible, err := waitForQuestKlineWindowVisible(context.Background(), questVisibilityQueries(t, db, symbols, poll).WithExchange(exchange), 3, "1m", 60_000, 240_000)
	if visible || err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("missing symbol visibility = (%v, %v), want fail-closed timeout", visible, err)
	}
}

func TestQuestKlineWindowVisibleUsesExplicitSymbolState(t *testing.T) {
	sid := int32(4)
	// The legacy catalog's instrument is always open, so the gap would be a hole there. Only the explicit
	// runtime catalog knows the calendar that closes it.
	legacy := NewCatalog()
	legacy.Cache(&Instrument{ID: sid, Scope: "legacy", Kind: KindSpot, Symbol: "LEGACY/USDT", Base: "LEGACY", Quote: "USDT"})

	explicit := NewCatalog()
	testBindCalendar(explicit, &Instrument{ID: sid, Scope: "explicit", Kind: KindSpot, Symbol: "EXPLICIT/USDT", Base: "EXPLICIT", Quote: "USDT"},
		"TEST.BREAK", testSessionsCalendar(t, [2]int64{60_000, 120_000}, [2]int64{180_000, 240_000}))
	exchange := &questVisibilityExchangeStub{info: &banexg.ExgInfo{Min1mHole: 0}}

	db := &visibilityDBStub{query: func(string, ...interface{}) (pgx.Rows, error) {
		return newInterfaceRows([][]any{{int64(60_000)}, {int64(180_000)}}), nil
	}}
	visible, err := questKlineWindowVisibleWithExSymbol(context.Background(), testQueries(t, db, true).WithExchange(exchange), sid, explicit.BySID(sid), "1m", 60_000, 240_000)
	if err != nil || !visible {
		t.Fatalf("explicit symbol visibility = (%v, %v), want visible", visible, err)
	}
	visible, err = questKlineWindowVisibleWithExSymbol(context.Background(), testQueries(t, db, true).WithExchange(exchange), sid, legacy.BySID(sid), "1m", 60_000, 240_000)
	if err != nil || visible {
		t.Fatalf("legacy symbol visibility = (%v, %v), want a hole", visible, err)
	}
}

func TestUpdatePendingInsContinuesAfterQuestVisibilityTimeout(t *testing.T) {
	poll := questScriptedPoll(1)

	queryRows := 0
	db := &visibilityDBStub{
		query: func(sql string, _ ...interface{}) (pgx.Rows, error) {
			if strings.Contains(sql, "FROM ins_kline_q") {
				queryRows++
				return newInterfaceRows([][]any{{int32(1), "1d", time.UnixMilli(100), int64(100), int64(200)}}), nil
			}
			if strings.Contains(sql, "SELECT cast(ts as long)/1000") {
				return newInterfaceRows(nil), nil
			}
			t.Fatalf("unexpected pending visibility query: %s", sql)
			return nil, nil
		},
	}

	if err := testQueries(t, db, true, poll).UpdatePendingIns(); err != nil {
		t.Fatalf("UpdatePendingIns returned timeout as fatal error: %v", err)
	}
	if queryRows != 1 {
		t.Fatalf("pending insert query count = %d, want 1", queryRows)
	}
}

type interfaceRows struct {
	rows         [][]any
	idx          int
	err          error
	valuesErrAt  int
	valuesErr    error
	valuesCalls  *int
	descriptions []pgconn.FieldDescription
}

func newInterfaceRows(rows [][]any) *interfaceRows {
	return &interfaceRows{rows: rows, idx: -1, valuesErrAt: -1}
}
func (r *interfaceRows) Close()     {}
func (r *interfaceRows) Err() error { return r.err }
func (r *interfaceRows) CommandTag() pgconn.CommandTag {
	return pgconn.CommandTag{}
}
func (r *interfaceRows) FieldDescriptions() []pgconn.FieldDescription { return r.descriptions }
func (r *interfaceRows) RawValues() [][]byte                          { return nil }
func (r *interfaceRows) Conn() *pgx.Conn                              { return nil }
func (r *interfaceRows) TypeMap() *pgtype.Map                         { return nil }
func (r *interfaceRows) Values() ([]any, error) {
	if r.valuesCalls != nil {
		*r.valuesCalls++
	}
	if r.idx == r.valuesErrAt {
		return nil, r.valuesErr
	}
	return r.rows[r.idx], nil
}
func (r *interfaceRows) Next() bool {
	r.idx++
	return r.idx < len(r.rows)
}
func (r *interfaceRows) Scan(dest ...any) error {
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

func awaitCalendarVersion(t *testing.T, q *Queries, want time.Time) error {
	t.Helper()
	return q.backend().AwaitVersion(context.Background(), q, calendarDaySpec, "calendar_id", "XSHG", want)
}
