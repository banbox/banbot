package data

import (
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

func TestValidateFeederRuntimeIdentityMultiMarketOptIn(t *testing.T) {
	spotSym := &orm.ExSymbol{ID: 1, Exchange: "binance", Market: banexg.MarketSpot, Symbol: "BTC/USDT"}
	perpSym := &orm.ExSymbol{ID: 2, Exchange: "binance", Market: banexg.MarketLinear, Symbol: "BTC/USDT:USDT"}
	invSym := &orm.ExSymbol{ID: 3, Exchange: "binance", Market: banexg.MarketInverse, Symbol: "BTC/USD:BTC"}
	foreignSym := &orm.ExSymbol{ID: 4, Exchange: "okx", Market: banexg.MarketSpot, Symbol: "BTC/USDT"}

	strictSymbols := orm.NewSymbolStateWithIdentity("binance", banexg.MarketLinear)
	strictDeps := &RuntimeDeps{
		Core:         &core.State{ExgName: "binance", Market: banexg.MarketLinear},
		Clock:        btime.NewClockState(true, nil),
		Config:       config.NewSnapshotWithDirs(&config.Config{MarketType: banexg.MarketLinear}, "", ""),
		Symbols:      strictSymbols,
		ExchangeName: "binance",
		MarketType:   banexg.MarketLinear,
		Exchange:     &banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}},
	}
	if err := validateFeederRuntimeIdentity(strictDeps, perpSym); err != nil {
		t.Fatalf("primary linear symbol rejected: %v", err)
	}
	if err := validateFeederRuntimeIdentity(strictDeps, spotSym); err == nil || !strings.Contains(err.Error(), "does not match runtime") {
		t.Fatalf("expected strict single-market feeder to reject spot symbol, got %v", err)
	}

	multiSymbols := orm.NewSymbolStateWithIdentity("binance", banexg.MarketLinear)
	multiSymbols.AllowExtraMarkets(banexg.MarketSpot)
	multiDeps := &RuntimeDeps{
		Core:         &core.State{ExgName: "binance", Market: banexg.MarketLinear},
		Clock:        btime.NewClockState(true, nil),
		Config:       config.NewSnapshotWithDirs(&config.Config{MarketType: banexg.MarketLinear, ExtraMarkets: []string{banexg.MarketSpot}}, "", ""),
		Symbols:      multiSymbols,
		ExchangeName: "binance",
		MarketType:   banexg.MarketLinear,
		Exchange:     &banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}},
	}
	if err := validateFeederRuntimeIdentity(multiDeps, perpSym); err != nil {
		t.Fatalf("multi-market feeder rejected linear symbol: %v", err)
	}
	if err := validateFeederRuntimeIdentity(multiDeps, spotSym); err != nil {
		t.Fatalf("multi-market feeder rejected opted-in spot symbol: %v", err)
	}
	if err := validateFeederRuntimeIdentity(multiDeps, invSym); err == nil {
		t.Fatal("multi-market feeder accepted unconfigured inverse symbol")
	}
	if err := validateFeederRuntimeIdentity(multiDeps, foreignSym); err == nil {
		t.Fatal("multi-market feeder accepted foreign exchange symbol")
	}
}

func TestHistoricalProviderRejectsReferenceSymbolCollidingWithPrimaryMarket(t *testing.T) {
	const exchange, pair, tf, account = "binance", "BTC/USDT", "1h", "default"
	primary := &orm.ExSymbol{ID: 1, Exchange: exchange, Market: banexg.MarketSpot, Symbol: pair}
	reference := &orm.ExSymbol{ID: 2, Exchange: exchange, Market: banexg.MarketMargin, Symbol: pair}
	symbols := orm.NewSymbolStateWithIdentity(exchange, primary.Market)
	symbols.AllowExtraMarkets(reference.Market)
	if err := symbols.SetExSymbols([]*orm.ExSymbol{primary, reference}); err != nil {
		t.Fatal(err)
	}
	state := strat.NewState()
	job := &strat.StratJob{Symbol: primary, Strat: &strat.TradeStrat{}}
	jobs := map[string]*strat.StratJob{"strategy": job}
	state.SetJobMap(account, pair+"_"+tf, jobs)
	p := &HistProvider{symbols: symbols}
	p.deps = &RuntimeDeps{Core: &core.State{ExgName: exchange, Market: primary.Market, BackTestMode: true}, Strategies: state}
	items := map[string]map[string]int{pair: {tf: 20}}
	if err := p.validateReferenceSymbols(items); err != nil {
		t.Fatalf("unused extra-market symbol blocked the primary feed: %v", err)
	}
	state.SetInfoJobMap(account, strat.DataSubKey(orm.SeriesSourceKline, reference.ID, tf), jobs)
	if err := p.SubWarmPairs(items, true); err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("colliding reference returned %v, want InvalidSymbol before grouping", err)
	}
}

func TestHistoricalWarmupDispatchesMixedMarketsInCloseOrder(t *testing.T) {
	const initial = 120_000
	clock := btime.NewClockState(true, nil)
	deps := &RuntimeDeps{Core: &core.State{BackTestMode: true, Market: banexg.MarketLinear}, Clock: clock}
	provider := &Provider[IHistDataFeeder]{deps: deps}
	var closed []int64
	makeFeeder := func(market string) *DBSeriesFeeder {
		return &DBSeriesFeeder{SeriesFeeder: SeriesFeeder{Feeder: Feeder{
			ExSymbol: &orm.ExSymbol{Market: market},
			CallBack: func(event *orm.DataSeries) { closed = append(closed, event.EndMS) },
		}}}
	}
	primary := makeFeeder(banexg.MarketLinear)
	reference := makeFeeder(banexg.MarketSpot)
	replay := provider.collectMarketWarmupCallbacks([]*WarmJob{{hold: primary}, {hold: reference}}, initial)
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
