package series

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func TestStorageRangeCacheIsolation(t *testing.T) {
	first := ormStorage.NewStorage(nil, true, t.Name()+":first").NewQueries(nil)
	second := ormStorage.NewStorage(nil, true, t.Name()+":second").NewQueries(nil)
	sibling := first.Storage().NewQueries(nil)
	On(first).sranges().set(srangesCacheKey{sid: 42, tbl: "bar_crypto_1m", timeframe: "1m"}, []srangeSpan{{StartMs: 100, StopMs: 200, HasData: true}})
	t.Cleanup(func() { On(first).DeleteCachedSRanges(42, "bar_crypto_1m", "1m") })
	if spans, ok := On(second).cachedSRangeSpans(42, "bar_crypto_1m", "1m"); ok || len(spans) != 0 {
		t.Fatal("another database observed uncommitted WAL coverage")
	}
	if spans, ok := On(sibling).cachedSRangeSpans(42, "bar_crypto_1m", "1m"); !ok || len(spans) != 1 {
		t.Fatal("same database lost read-after-write coverage")
	}
	On(second).DeleteCachedSRanges(42, "bar_crypto_1m", "1m")
	if _, ok := On(first).cachedSRangeSpans(42, "bar_crypto_1m", "1m"); !ok {
		t.Fatal("another database invalidated coverage")
	}
}

func TestExplicitSeriesQueryRequiresKlineRuntimeOptions(t *testing.T) {
	state := catalog.NewCatalogForVenue("runtime")
	exs := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT"}
	if err := state.CacheChecked(exs); err != nil {
		t.Fatal(err)
	}
	q := catalog.On(ormStorage.NewWithStorage(nil, ormStorage.NewStorage(nil, true, "storage:series-options"))).WithSeriesCatalog(state)
	if _, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: "1m", Fields: nil, StartMS: 1, EndMS: 2, Limit: 0, WithUnfinished: false}); err == nil || !strings.Contains(err.Error(), "K-line runtime options") {
		t.Fatalf("QuerySeriesFields error = %v, want missing K-line runtime options error", err)
	}
}

func TestExplicitKlineRuntimeRequiresClockForQueryAndWrite(t *testing.T) {
	state := catalog.NewCatalogForVenue("runtime")
	exs := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT"}
	if err := state.CacheChecked(exs); err != nil {
		t.Fatal(err)
	}
	exchange := &ormtest.ListDateExchange{InfoX: &banexg.ExgInfo{ID: "runtime", MarketType: banexg.MarketSpot}}
	q := catalog.On(ormStorage.NewWithStorage(nil, ormStorage.NewStorage(nil, true, "storage:missing-clock"))).
		WithSeriesCatalog(state).
		WithExchange(exchange).
		WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{})
	if _, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: "1m", Fields: nil, StartMS: 1, EndMS: 2, Limit: 0, WithUnfinished: false}); err == nil ||
		err.Code != core.ErrBadConfig || !strings.Contains(err.Error(), "runtime clock") {
		t.Fatalf("QuerySeriesFields error = %v, want missing runtime clock error", err)
	}
	if err := On(q).SetUnfinish(context.Background(), exs.ID, "1m", 2, nil); err == nil ||
		err.Code != core.ErrBadConfig || !strings.Contains(err.Error(), "runtime clock") {
		t.Fatalf("SetUnfinish error = %v, want missing runtime clock error", err)
	}
	wantClockErr := func(name string, err *errs.Error) {
		t.Helper()
		if err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Error(), "runtime clock") {
			t.Fatalf("%s error = %v, want missing runtime clock error", name, err)
		}
	}
	_, insertErr := On(q).InsertKLines(context.Background(), "1m", exs.ID, []*banexg.Kline{{Time: 1}})
	wantClockErr("InsertKLines", insertErr)
	_, insertAutoErr := On(q).InsertKLinesAuto(context.Background(), "1m", exs, []*banexg.Kline{{Time: 1}}, false)
	wantClockErr("InsertKLinesAuto", insertAutoErr)
	_, seriesErr := On(q).Insert(context.Background(), InsertRequest{TimeFrame: "1m", Sid: exs.ID, Rows: []*orm.DataSeries{{Sid: exs.ID, TimeMS: 1}}})
	wantClockErr("InsertOHLCVSeries", seriesErr)
	_, seriesAutoErr := On(q).Insert(context.Background(), InsertRequest{TimeFrame: "1m", Ins: exs, Rows: []*orm.DataSeries{{Sid: exs.ID, TimeMS: 1}}, AggBig: false})
	wantClockErr("InsertOHLCVSeriesAuto", seriesAutoErr)
	wantClockErr("UpdateKRange", On(q).UpdateKRange(context.Background(), exs, "1m", 1, 2, false))
}

func TestExplicitSeriesQueryRequiresExchangeAdapter(t *testing.T) {
	state := catalog.NewCatalogForVenue("runtime")
	exs := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT"}
	if err := state.CacheChecked(exs); err != nil {
		t.Fatal(err)
	}
	q := catalog.On(ormStorage.NewWithStorage(nil, ormStorage.NewStorage(nil, true, "storage:series-exchange"))).
		WithSeriesCatalog(state).
		WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{NowMS: 123, ClockValid: true})
	if _, err := On(q).Read(context.Background(), ReadRequest{Ins: exs, TimeFrame: "1m", Fields: nil, StartMS: 1, EndMS: 2, Limit: 0, WithUnfinished: false}); err == nil || !strings.Contains(err.Error(), "exchange adapter") {
		t.Fatalf("QuerySeriesFields error = %v, want missing exchange adapter error", err)
	}
}
