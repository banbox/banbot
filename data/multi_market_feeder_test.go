package data

import (
	"slices"
	"strings"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func TestValidateFeederRuntimeIdentityMultiMarketOptIn(t *testing.T) {
	spotSym := &orm.Instrument{ID: 1, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	perpSym := &orm.Instrument{ID: 2, Scope: "binance", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"}
	invSym := &orm.Instrument{ID: 3, Scope: "binance", Kind: orm.KindPerp, Inverse: true, Symbol: "BTC/USD:BTC", Base: "BTC", Quote: "USD", Settle: "BTC"}
	foreignSym := &orm.Instrument{ID: 4, Scope: "okx", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}

	strictSymbols := testMarketCatalog(exgmarket.MarketsOf(testVenue("binance", banexg.MarketLinear)), spotSym, perpSym)
	strictDeps := &RuntimeDeps{
		Env: &rtenv.Env{Core: &core.State{}, Clock: btime.NewClockState(true, nil), Config: config.NewSpecWithDirs(&config.Config{}, "", ""), Symbols: strictSymbols},

		ExchangeName: "binance",
		MarketType:   banexg.MarketLinear,
		Exchange:     exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}}),
	}
	if err := ValidateFeederRuntimeIdentity(strictDeps, perpSym); err != nil {
		t.Fatalf("primary linear symbol rejected: %v", err)
	}
	if err := ValidateFeederRuntimeIdentity(strictDeps, spotSym); err == nil || !strings.Contains(err.Error(), "does not match runtime") {
		t.Fatalf("expected strict single-market feeder to reject spot symbol, got %v", err)
	}

	// a runtime opts into the spot instruments of the venue by configuring a spot market next to the linear one
	// the linear market lists USDT-settled contracts only: the inverse perp is no instrument of the runtime
	linearVenue, spotVenue := testVenue("binance", banexg.MarketLinear), testVenue("binance", banexg.MarketSpot)
	multiMarkets := &exgmarket.Markets{}
	multiMarkets.AddMarket(&exgmarket.MarketCtx{Label: "linear", Type: banexg.MarketLinear, Settles: []string{"USDT"}}, linearVenue, linearVenue)
	multiMarkets.AddMarket(&exgmarket.MarketCtx{Label: "spot", Type: banexg.MarketSpot}, spotVenue, spotVenue)
	multiSymbols := testMarketCatalog(multiMarkets, spotSym, perpSym, invSym, foreignSym)
	multiDeps := &RuntimeDeps{
		Env: &rtenv.Env{Core: &core.State{}, Clock: btime.NewClockState(true, nil), Config: config.NewSpecWithDirs(&config.Config{}, "", ""), Symbols: multiSymbols, Markets: multiMarkets},
	}
	if err := ValidateFeederRuntimeIdentity(multiDeps, perpSym); err != nil {
		t.Fatalf("multi-market feeder rejected linear symbol: %v", err)
	}
	if err := ValidateFeederRuntimeIdentity(multiDeps, spotSym); err != nil {
		t.Fatalf("multi-market feeder rejected opted-in spot symbol: %v", err)
	}
	if err := ValidateFeederRuntimeIdentity(multiDeps, invSym); err == nil {
		t.Fatal("multi-market feeder accepted unconfigured inverse symbol")
	}
	if err := ValidateFeederRuntimeIdentity(multiDeps, foreignSym); err == nil {
		t.Fatal("multi-market feeder accepted foreign exchange symbol")
	}
}

// The same symbol listed by two markets is two instruments: the provider holds one feeder per sid, warms them in
// symbol-then-sid order and drops them independently.
func TestProviderKeepsSameSymbolOfTwoMarketsAsTwoHolders(t *testing.T) {
	const tf = "1h"
	insA := &orm.Instrument{ID: 1, Scope: "venue_a", Kind: orm.KindSpot, Symbol: "AAA", Base: "AAA", Quote: "USD"}
	insB := &orm.Instrument{ID: 2, Scope: "venue_b", Kind: orm.KindSpot, Symbol: "AAA", Base: "AAA", Quote: "USD"}
	symbols := catalog.NewCatalogForVenue("venue_a")
	if err := symbols.SetInstruments([]*orm.Instrument{insB, insA}); err != nil {
		t.Fatal(err)
	}
	var created, warmed []string
	p := &FeederSet{
		Deps: &RuntimeDeps{
			Env: &rtenv.Env{Symbols: symbols},
		},
		Holders: make(map[int32]IDataFeeder),
		WsSubs:  engine.NewState().WsJobs(nil),
		NewFeeder: func(ins *orm.Instrument, _ []string) (IDataFeeder, *errs.Error) {
			created = append(created, ins.Scope)
			return &stubDataFeeder{sid: ins.ID, symbol: ins.Symbol, warmLog: &warmed}, nil
		},
	}
	items := map[int32]map[string]int{insB.ID: {tf: 5}, insA.ID: {tf: 7}}
	holds, sinceMap, _, err := p.SubWarmPairs(items, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(holds) != 2 || len(sinceMap) != 2 || len(p.HolderSnapshot()) != 2 {
		t.Fatalf("holders=%d since=%v snapshot=%d, want two of each", len(holds), sinceMap, len(p.HolderSnapshot()))
	}
	if !slices.Equal(created, []string{"venue_a", "venue_b"}) || !slices.Equal(warmed, []string{"AAA:7", "AAA:5"}) {
		t.Fatalf("created=%v warmed=%v, want sid order venue_a, venue_b", created, warmed)
	}
	holdA, okA := p.GetHolder(insA.ID)
	holdB, okB := p.GetHolder(insB.ID)
	if !okA || !okB || holdA == holdB || holdA.GetSid() != insA.ID || holdB.GetSid() != insB.ID {
		t.Fatalf("holders are not kept apart per sid: %v %v", holdA, holdB)
	}
	// dropping one market's instrument leaves the other's holder in place
	p.UnSubPairs(insA.ID)
	if _, ok := p.GetHolder(insA.ID); ok {
		t.Fatal("UnSubPairs kept the holder of the removed sid")
	}
	if _, ok := p.GetHolder(insB.ID); !ok {
		t.Fatal("UnSubPairs removed the holder of the other market's sid")
	}
	// delOther: a subscription of one sid drops the other
	if _, _, del, err := p.SubWarmPairs(map[int32]map[string]int{insA.ID: {tf: 7}}, true, nil); err != nil || !slices.Equal(del, []int32{insB.ID}) {
		t.Fatalf("delOther dropped %v, err=%v, want only sid %d", del, err, insB.ID)
	}
}

func TestHistoricalWarmupDispatchesMixedMarketsInCloseOrder(t *testing.T) {
	const initial = 120_000
	clock := btime.NewClockState(true, nil)
	// one linear market: the spot instrument is outside the runtime's markets = reference data
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: clock, Symbols: testMarketCatalog(exgmarket.MarketsOf(testVenue("venue", banexg.MarketLinear)))},
	}
	provider := &FeederSet{Deps: deps}
	var closed []int64
	makeFeeder := func(kind string) *DBSeriesFeeder {
		return &DBSeriesFeeder{SeriesFeeder: SeriesFeeder{Feeder: Feeder{
			Instrument: &orm.Instrument{Kind: kind},
			CallBack:   func(event *orm.DataSeries) { closed = append(closed, event.EndMS) },
		}}}
	}
	primary := makeFeeder(orm.KindPerp)
	reference := makeFeeder(orm.KindSpot)
	replay := provider.CollectMarketWarmupCallbacks([]*WarmJob{{Hold: primary}, {Hold: reference}}, initial)
	primary.CallBack(&orm.DataSeries{EndMS: 180_000})
	primary.CallBack(&orm.DataSeries{EndMS: 240_000})
	reference.CallBack(&orm.DataSeries{EndMS: 120_000})
	reference.CallBack(&orm.DataSeries{EndMS: 180_000})
	if len(closed) != 0 {
		t.Fatalf("callbacks reached the strategy before warmup collection: %v", closed)
	}
	replay(true)
	if !slices.Equal(closed, []int64{120_000, 180_000, 180_000, 240_000}) || clock.TimeMS() != initial {
		t.Fatalf("replay closes=%v, restored clock=%d", closed, clock.TimeMS())
	}
}
