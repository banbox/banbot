package orm

import (
	"context"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestStorageCloseConcurrent(t *testing.T) {
	var closed atomic.Int32
	storage := &Storage{closeFn: func() { closed.Add(1) }}
	var calls sync.WaitGroup
	for index := 0; index < 32; index++ {
		calls.Add(1)
		go func() {
			defer calls.Done()
			storage.Close()
		}()
	}
	calls.Wait()
	if closed.Load() != 1 {
		t.Fatalf("pool closed %d times", closed.Load())
	}
}

func TestStorageQueryBackendAndCoordination(t *testing.T) {
	quest := NewStorage(nil, true, "database:first")
	postgres := NewStorage(nil, false, "database:second")
	if !quest.NewQueries(nil).isQuestDB() || postgres.NewQueries(nil).isQuestDB() {
		t.Fatal("query backend is not storage-bound")
	}
	if quest.ProcessLockRoot() == postgres.ProcessLockRoot() {
		t.Fatal("independent databases share coordination root")
	}
	if quest.ProcessLockRoot() != NewStorage(nil, true, quest.Identity()).ProcessLockRoot() {
		t.Fatal("same database does not share coordination root")
	}
	if quest.NewQueries(nil).WithTx(nil).Storage() != quest {
		t.Fatal("transaction loses storage binding")
	}
	exchange := &listDateExchange{}
	q := quest.NewQueries(nil).WithExchange(exchange).WithKlineRuntimeOptions(KlineRuntimeOptions{NowMS: 42, ClockValid: true})
	tx := q.WithTx(nil)
	if tx.exchange != exchange || tx.klineRuntimeOptions().NowMS != 42 {
		t.Fatal("transaction loses explicit query dependencies")
	}
}

func TestStorageRangeCacheIsolation(t *testing.T) {
	first := NewStorage(nil, true, t.Name()+":first").NewQueries(nil)
	second := NewStorage(nil, true, t.Name()+":second").NewQueries(nil)
	sibling := NewStorage(nil, true, first.Storage().Identity()).NewQueries(nil)
	key := first.srangesKey(42, "bar_crypto_1m", "1m")
	srangesCacheLock.Lock()
	srangesCache[key] = &srangesCacheEntry{spans: []srangeSpan{{StartMs: 100, StopMs: 200, HasData: true}}}
	srangesCacheLock.Unlock()
	t.Cleanup(func() { first.deleteCachedSRanges(42, "bar_crypto_1m", "1m") })
	if spans, ok := second.cachedSRangeSpans(42, "bar_crypto_1m", "1m"); ok || len(spans) != 0 {
		t.Fatal("another database observed uncommitted WAL coverage")
	}
	if spans, ok := sibling.cachedSRangeSpans(42, "bar_crypto_1m", "1m"); !ok || len(spans) != 1 {
		t.Fatal("same database lost read-after-write coverage")
	}
	second.deleteCachedSRanges(42, "bar_crypto_1m", "1m")
	if _, ok := first.cachedSRangeSpans(42, "bar_crypto_1m", "1m"); !ok {
		t.Fatal("another database invalidated coverage")
	}
}

func TestStorageBoundQueriesDoNotFallBackToLegacySymbols(t *testing.T) {
	other := NewCatalog()
	legacy := &Instrument{ID: 7, Scope: "legacy", Kind: KindSpot, Symbol: "LEGACY/USDT", Base: "LEGACY", Quote: "USDT"}
	if err := other.CacheChecked(legacy); err != nil {
		t.Fatal(err)
	}
	explicit := NewCatalogForVenue("runtime")
	bound := &Instrument{ID: 7, Scope: "runtime", Kind: KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT"}
	if err := explicit.CacheChecked(bound); err != nil {
		t.Fatal(err)
	}
	q := NewWithStorage(nil, NewStorage(nil, true, "storage:bound"))
	if got := q.symbolByID(7); got != nil {
		t.Fatalf("storage-bound query fell back to legacy symbol %q", got.Symbol)
	}
	if got := q.WithSeriesCatalog(explicit).symbolByID(7); got == nil || got.ID != bound.ID || got.Symbol != bound.Symbol {
		t.Fatalf("explicit symbol state was not used: got=%+v", got)
	}
}

func TestExplicitStorageSymbolMutationsRequireState(t *testing.T) {
	q := NewWithStorage(nil, NewStorage(nil, true, "storage:requires-symbol-state"))
	if _, err := q.AddInstruments(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "explicit symbol state") {
		t.Fatalf("AddSymbols error = %v, want explicit symbol state error", err)
	}
	if err := q.SetListMS(context.Background(), SetListMSParams{ID: 1}); err == nil || !strings.Contains(err.Error(), "explicit symbol state") {
		t.Fatalf("SetListMS error = %v, want explicit symbol state error", err)
	}
	if err := q.SetAggRules(context.Background(), SetAggRulesParams{ID: 1}); err == nil || !strings.Contains(err.Error(), "explicit symbol state") {
		t.Fatalf("SetAggRules error = %v, want explicit symbol state error", err)
	}
	if err := q.LoadVenue("binance"); err == nil || !strings.Contains(err.Error(), "explicit symbol state") {
		t.Fatalf("LoadExgSymbols error = %v, want explicit symbol state error", err)
	}
	if _, err := q.WithKlineRuntimeOptions(KlineRuntimeOptions{NowMS: 1, ClockValid: true}).GetAdjs(7); err == nil || !strings.Contains(err.Error(), "explicit symbol state") {
		t.Fatalf("GetAdjs error = %v, want explicit symbol state error", err)
	}
}

func TestGetAdjsUsesBoundStorageConnection(t *testing.T) {
	other := NewCatalog()
	if err := other.CacheChecked(&Instrument{
		ID: 7, Scope: "legacy", Kind: KindSpot, Symbol: "LEGACY/USDT", Base: "LEGACY", Quote: "USDT",
	}); err != nil {
		t.Fatal(err)
	}

	state := NewCatalogForVenue("runtime")
	if err := state.CacheChecked(&Instrument{
		ID: 7, Scope: "runtime", Kind: KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT",
	}); err != nil {
		t.Fatal(err)
	}
	storage := NewStorage(nil, true, "storage:get-adjs")
	q := NewWithStorage(nil, storage).WithSeriesCatalog(state).WithKlineRuntimeOptions(KlineRuntimeOptions{
		NowMS: 123, ClockValid: true,
	})
	if _, err := q.GetAdjs(7); err == nil || !strings.Contains(err.Error(), "storage pool is not configured") {
		t.Fatalf("GetAdjs error = %v, want bound storage pool error", err)
	}
}

func TestExplicitGetAdjsRequiresKlineRuntimeOptions(t *testing.T) {
	state := NewCatalogForVenue("runtime")
	if err := state.CacheChecked(&Instrument{
		ID: 7, Scope: "runtime", Kind: KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT",
	}); err != nil {
		t.Fatal(err)
	}
	q := NewWithStorage(nil, NewStorage(nil, true, "storage:get-adjs-options")).WithSeriesCatalog(state)
	if _, err := q.GetAdjs(7); err == nil || !strings.Contains(err.Error(), "K-line runtime options") {
		t.Fatalf("GetAdjs error = %v, want missing K-line runtime options error", err)
	}
}

func TestExplicitSeriesQueryRequiresKlineRuntimeOptions(t *testing.T) {
	state := NewCatalogForVenue("runtime")
	exs := &Instrument{ID: 7, Scope: "runtime", Kind: KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT"}
	if err := state.CacheChecked(exs); err != nil {
		t.Fatal(err)
	}
	q := NewWithStorage(nil, NewStorage(nil, true, "storage:series-options")).WithSeriesCatalog(state)
	if _, err := q.Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: "1m", Fields: nil, StartMS: 1, EndMS: 2, Limit: 0, WithUnfinished: false}); err == nil || !strings.Contains(err.Error(), "K-line runtime options") {
		t.Fatalf("QuerySeriesFields error = %v, want missing K-line runtime options error", err)
	}
}

func TestExplicitKlineRuntimeRequiresClockForQueryAndWrite(t *testing.T) {
	state := NewCatalogForVenue("runtime")
	exs := &Instrument{ID: 7, Scope: "runtime", Kind: KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT"}
	if err := state.CacheChecked(exs); err != nil {
		t.Fatal(err)
	}
	exchange := &listDateExchange{info: &banexg.ExgInfo{ID: "runtime", MarketType: banexg.MarketSpot}}
	q := NewWithStorage(nil, NewStorage(nil, true, "storage:missing-clock")).
		WithSeriesCatalog(state).
		WithExchange(exchange).
		WithKlineRuntimeOptions(KlineRuntimeOptions{})
	if _, err := q.Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: "1m", Fields: nil, StartMS: 1, EndMS: 2, Limit: 0, WithUnfinished: false}); err == nil ||
		err.Code != core.ErrBadConfig || !strings.Contains(err.Error(), "runtime clock") {
		t.Fatalf("QuerySeriesFields error = %v, want missing runtime clock error", err)
	}
	if err := q.SetUnfinish(exs.ID, "1m", 2, nil); err == nil ||
		err.Code != core.ErrBadConfig || !strings.Contains(err.Error(), "runtime clock") {
		t.Fatalf("SetUnfinish error = %v, want missing runtime clock error", err)
	}
	wantClockErr := func(name string, err *errs.Error) {
		t.Helper()
		if err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Error(), "runtime clock") {
			t.Fatalf("%s error = %v, want missing runtime clock error", name, err)
		}
	}
	_, insertErr := q.InsertKLines("1m", exs.ID, []*banexg.Kline{{Time: 1}})
	wantClockErr("InsertKLines", insertErr)
	_, insertAutoErr := q.InsertKLinesAuto("1m", exs, []*banexg.Kline{{Time: 1}}, false)
	wantClockErr("InsertKLinesAuto", insertAutoErr)
	_, seriesErr := q.Insert(context.Background(), InsertRequest{TimeFrame: "1m", Sid: exs.ID, Rows: []*DataSeries{{Sid: exs.ID, TimeMS: 1}}})
	wantClockErr("InsertOHLCVSeries", seriesErr)
	_, seriesAutoErr := q.Insert(context.Background(), InsertRequest{TimeFrame: "1m", Ins: exs, Rows: []*DataSeries{{Sid: exs.ID, TimeMS: 1}}, AggBig: false})
	wantClockErr("InsertOHLCVSeriesAuto", seriesAutoErr)
	wantClockErr("UpdateKRange", q.UpdateKRange(exs, "1m", 1, 2, false))
}

func TestExplicitSeriesQueryRequiresExchangeAdapter(t *testing.T) {
	state := NewCatalogForVenue("runtime")
	exs := &Instrument{ID: 7, Scope: "runtime", Kind: KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT"}
	if err := state.CacheChecked(exs); err != nil {
		t.Fatal(err)
	}
	q := NewWithStorage(nil, NewStorage(nil, true, "storage:series-exchange")).
		WithSeriesCatalog(state).
		WithKlineRuntimeOptions(KlineRuntimeOptions{NowMS: 123, ClockValid: true})
	if _, err := q.Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: "1m", Fields: nil, StartMS: 1, EndMS: 2, Limit: 0, WithUnfinished: false}); err == nil || !strings.Contains(err.Error(), "exchange adapter") {
		t.Fatalf("QuerySeriesFields error = %v, want missing exchange adapter error", err)
	}
}

func TestExplicitQueryStateIsUsedByEnsureListDates(t *testing.T) {
	storage := testStorage(t, false)
	q := storage.NewQueries(nil)
	exchange := &listDateExchange{info: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot}}
	if err := EnsureListDatesWithStateAndOptions(q, nil, exchange, nil, nil, testKlineOptions(storage)); err == nil || !strings.Contains(err.Error(), "explicit symbol state") {
		t.Fatalf("EnsureListDates error = %v, want explicit symbol state error", err)
	}

	state := NewCatalogForVenue("test")
	q = q.WithSeriesCatalog(state)
	if got, err := resolveQuerySymbolState(q, nil); err != nil || got != state {
		t.Fatalf("query-bound state = %p, err=%v; want %p", got, err, state)
	}
}

func TestExplicitSymbolStateConnDoesNotFallBackToLegacyStorage(t *testing.T) {
	state := NewCatalogWithAllocator(NewSIDAllocatorForStorage("explicit:"+t.Name(), t.TempDir()))
	_, _, err := state.Conn(context.Background())
	if err == nil || !strings.Contains(err.Error(), "not bound to storage") {
		t.Fatalf("explicit symbol state connection error = %v, want fail-closed storage error", err)
	}
}

func TestStorageBoundCompactStateAndRewriteIntentAreIsolated(t *testing.T) {
	first := NewStorage(nil, true, t.Name()+":first")
	second := NewStorage(nil, true, t.Name()+":second")
	t.Cleanup(func() {
		_ = os.RemoveAll(first.ProcessLockRoot())
		_ = os.RemoveAll(second.ProcessLockRoot())
	})
	q := first.NewQueries(nil)
	q.MarkTableForCompact("sranges_q", 3)
	first.cpt.mu.Lock()
	firstPending := first.cpt.tables["sranges_q"].pendingRows
	first.cpt.mu.Unlock()
	second.cpt.mu.Lock()
	_, secondSeen := second.cpt.tables["sranges_q"]
	second.cpt.mu.Unlock()
	if firstPending != 3 || secondSeen {
		t.Fatalf("compact state crossed storage owners: first=%d secondSeen=%t", firstPending, secondSeen)
	}

	intent := &qdbx.Intent{Version: 1, Source: "source", Temp: "temp", Backup: "backup"}
	if err := first.swapper().Intents.Save(intent); err != nil {
		t.Fatal(err)
	}
	if got, err := second.swapper().Intents.Load("source"); err != nil || got != nil {
		t.Fatalf("rewrite intent leaked to another storage: intent=%+v err=%v", got, err)
	}
	if got, err := first.swapper().Intents.Load("source"); err != nil || got == nil {
		t.Fatalf("rewrite intent missing from owner storage: intent=%+v err=%v", got, err)
	}
	if err := first.swapper().Intents.Remove("source"); err != nil {
		t.Fatal(err)
	}
}

func TestStorageEnsureSchemaRunsBackendMigrationOncePerIdentity(t *testing.T) {
	var pgCalls, qdbCalls int
	var qdbRoot string
	hooks := WithStorageOptions(func(o *StorageOptions) {
		o.Hooks.RunPgMigrations = func(context.Context, *pgxpool.Pool) *errs.Error {
			pgCalls++
			return nil
		}
		o.Hooks.RunQdbMigrations = func(_ context.Context, s *Storage) *errs.Error {
			qdbCalls++
			qdbRoot = s.ProcessLockRoot()
			return nil
		}
	})
	autoCreate := &config.DatabaseConfig{AutoCreate: true}

	if err := NewStorage(nil, false, "database:ensure-schema-off", hooks).EnsureSchema(context.Background(), &config.DatabaseConfig{}); err != nil {
		t.Fatal(err)
	}
	if pgCalls != 0 {
		t.Fatalf("auto_create=false ran %d migrations", pgCalls)
	}

	pg := NewStorage(nil, false, "database:ensure-schema-pg", hooks)
	for range 2 {
		if err := pg.EnsureSchema(context.Background(), autoCreate); err != nil {
			t.Fatal(err)
		}
	}
	if pgCalls != 1 || qdbCalls != 0 {
		t.Fatalf("timescale schema calls pg=%d qdb=%d", pgCalls, qdbCalls)
	}

	quest := NewStorage(nil, true, "database:ensure-schema-qdb", hooks)
	if err := quest.EnsureSchema(context.Background(), autoCreate); err != nil {
		t.Fatal(err)
	}
	if qdbCalls != 1 || qdbRoot != quest.ProcessLockRoot() {
		t.Fatalf("questdb schema calls=%d root=%q want %q", qdbCalls, qdbRoot, quest.ProcessLockRoot())
	}
}

func TestStorageEnsureSchemaRetriesAfterFailure(t *testing.T) {
	calls := 0
	storage := NewStorage(nil, false, "database:ensure-schema-retry", WithStorageOptions(func(o *StorageOptions) {
		o.Hooks.RunPgMigrations = func(context.Context, *pgxpool.Pool) *errs.Error {
			calls++
			if calls == 1 {
				return errs.NewMsg(core.ErrDbExecFail, "migration failed")
			}
			return nil
		}
	}))
	autoCreate := &config.DatabaseConfig{AutoCreate: true}
	if err := storage.EnsureSchema(context.Background(), autoCreate); err == nil {
		t.Fatal("expected first migration failure")
	}
	if err := storage.EnsureSchema(context.Background(), autoCreate); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("failed migration was cached, calls=%d", calls)
	}
}
