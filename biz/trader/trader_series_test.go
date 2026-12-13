package trader

import (
	"strings"
	"sync"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"

	ta "github.com/banbox/banta"
)

func TestParallelErrorSelectionIsDeterministic(t *testing.T) {
	results := []parallelError{
		{key: "z-job", err: errs.NewMsg(errs.CodeRunTime, "z")},
		{key: "a-job", err: errs.NewMsg(errs.CodeRunTime, "a")},
		{key: "m-job", err: errs.NewMsg(errs.CodeRunTime, "m")},
	}
	for run := 0; run < 20; run++ {
		errCh := make(chan parallelError, len(results))
		var wg sync.WaitGroup
		for _, result := range results {
			wg.Add(1)
			go func(result parallelError) {
				defer wg.Done()
				errCh <- result
			}(result)
		}
		wg.Wait()
		close(errCh)
		if err := selectParallelError(errCh); err == nil || err.Message() != "a" {
			t.Fatalf("run %d selected error = %v, want a", run, err)
		}
	}
}

func TestOHLCVSeriesUsesOnDataWithMainRole(t *testing.T) {
	env, err := ta.NewBarEnv("binance", "spot", "BTC/USDT", "1m")
	if err != nil {
		t.Fatalf("NewBarEnv failed: %v", err)
	}
	dataCalls := 0
	job := &strat.StratJob{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnData: func(s *strat.StratJob, data *strat.DataEvent) {
					dataCalls++
					if !data.IsMain() || !data.IsKline() || data.Role != strat.DataRoleMain {
						t.Fatalf("unexpected main data role: %v", data.Role)
					}
					if data.Symbol == nil || data.Symbol.ID != 11 {
						t.Fatalf("unexpected main data symbol: %+v", data.Symbol)
					}
					if data.Float64("signal") != 2.5 {
						t.Fatalf("OnData did not receive the processed field: %+v", data.Raw("signal"))
					}
				},
			},
		},
		Env:       env,
		DataHub:   strat.NewDataHub(),
		Ins:       &orm.Instrument{ID: 11, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		TimeFrame: "1m",
		Account:   config.DefAcc,
		IsWarmUp:  true,
	}
	bar := &orm.InfoKline{
		PairTFKline: &banexg.PairTFKline{
			Kline:     banexg.Kline{Time: 1_700_000_000_000},
			Symbol:    "BTC/USDT",
			TimeFrame: "1m",
		},
		Sid:      11,
		IsWarmUp: true,
	}
	evt := orm.KlineToDataSeries(bar)
	evt.Values["signal"] = 2.5

	trader := &Trader{}
	fields := engine.Of(job).Eng().SetData(evt)
	if err := trader.onAccountDataSeriesJob(nil, job, evt, fields, false); err != nil {
		t.Fatalf("onAccountDataSeriesJob returned error: %v", err)
	}
	if dataCalls != 1 {
		t.Fatalf("expected OnData once, got %d", dataCalls)
	}
}

func TestNonKlineOHLCVShapeTriggersOnlyOnData(t *testing.T) {
	oldAccounts := testAccounts
	testAccounts = map[string]*config.AccountConfig{config.DefAcc: {}}
	t.Cleanup(func() {
		testAccounts = oldAccounts
	})
	trader, deps := explicitTraderForTest(t, &orm.Instrument{ID: 11, Symbol: "CPI_US"})

	dataCalls := 0
	job := &strat.StratJob{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnData: func(_ *strat.StratJob, data *strat.DataEvent) {
					dataCalls++
					if data.Role != strat.DataRoleCustom || data.IsKline() {
						t.Fatalf("unexpected custom data role: %v", data.Role)
					}
				},
				OnBar: func(_ *strat.StratJob) { t.Fatal("custom source must not enter OnBar") },
			},
		},
		DataHub: strat.NewDataHub(),
		Ins:     &orm.Instrument{ID: 11, Symbol: "CPI_US"},
	}
	deps.Strategies.SetInfoJobMap(config.DefAcc, series.DataSubKey("macro", 11, "1d"), job)
	evt := &orm.DataSeries{
		Source: "macro", Sid: 11, TimeFrame: "1d", TimeMS: 100, EndMS: 200, Closed: true,
		Values: map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0},
	}
	if err := trader.FeedDataSeries(evt); err != nil {
		t.Fatalf("FeedDataSeries returned error: %v", err)
	}
	if dataCalls != 1 {
		t.Fatalf("expected one OnData call, got %d", dataCalls)
	}
}

func TestPrimaryAndSideSubscriptionDoesNotDuplicateMainDelivery(t *testing.T) {
	trader, deps := explicitTraderForTest(t)

	exs := &orm.Instrument{ID: 11, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	env, err := ta.NewBarEnv("binance", "spot", exs.Symbol, "1m")
	if err != nil {
		t.Fatalf("NewBarEnv failed: %v", err)
	}
	dataCalls := 0
	barCalls := 0
	job := &strat.StratJob{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnData: func(_ *strat.StratJob, data *strat.DataEvent) {
					dataCalls++
					t.Fatalf("the main bar must reach OnBar only, got role %v", data.Role)
				},
				OnBar: func(_ *strat.StratJob) { barCalls++ },
			},
		},
		Env: env, DataHub: strat.NewDataHub(), Ins: exs, TimeFrame: "1m", Account: config.DefAcc,
	}
	deps.Strategies.SetJobMap(config.DefAcc, strat.Key(exs, "1m"), map[string]*strat.StratJob{"job": job})
	deps.Strategies.SetInfoJobMap(config.DefAcc, series.DataSubKey("kline", exs.ID, "1m"), job)
	evt := orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{Time: 60_000, Close: 1}, nil, true, true)
	if err := trader.onAccountDataSeries(&accountRun{key: config.DefAcc, name: config.DefAcc, mgr: trader.orderManager(config.DefAcc)}, env, evt, nil, false); err != nil {
		t.Fatalf("onAccountDataSeries returned error: %v", err)
	}
	if dataCalls != 0 || barCalls != 1 {
		t.Fatalf("expected one OnBar dispatch and no OnData, got data=%d bar=%d", dataCalls, barCalls)
	}
}

// Two runtimes that own different symbol catalogs resolve the same SID-only
// series to their own symbol; neither reads a process-wide catalog.
func TestTraderRuntimeUsesOwnedSymbolStateForSIDOnlySeries(t *testing.T) {
	var got []string
	newJob := func() *strat.StratJob {
		return &strat.StratJob{
			Strat: &strat.TradeStrat{
				Handlers: strat.Handlers{
					OnData: func(_ *strat.StratJob, data *strat.DataEvent) {
						if data.Symbol == nil {
							t.Fatal("OnData received no resolved symbol")
						}
						got = append(got, data.Symbol.Symbol)
					},
				},
			},
			DataHub: strat.NewDataHub(),
		}
	}
	subKey := series.DataSubKey("macro", 7, "1d")
	for index, name := range []string{"first", "second"} {
		symbols := ormCatalog.NewCatalogForVenue(name)
		if err := symbols.SetInstruments([]*orm.Instrument{{
			ID: 7, Scope: name, Kind: orm.KindSpot, Symbol: strings.ToUpper(name) + "/USDT",
		}}); err != nil {
			t.Fatal(err)
		}
		strategies := engine.NewState()
		strategies.SetInfoJobMap(config.DefAcc, subKey, newJob())
		trader := newCompleteTraderForTest(t, &biz.RuntimeDeps{
			Env:        &rtenv.Env{Symbols: symbols, Markets: marketsTyped(exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: name, MarketType: banexg.MarketSpot}}), banexg.MarketSpot)},
			Strategies: strategies,
			// the runtime's market is the spot market of the venue the instrument is scoped to
		})
		if err := trader.FeedDataSeries(&orm.DataSeries{
			Source: "macro", Sid: 7, TimeFrame: "1d", Values: map[string]any{"signal": float64(index + 1)},
		}); err != nil {
			t.Fatalf("%s FeedDataSeries returned error: %v", name, err)
		}
	}
	if len(got) != 2 || got[0] != "FIRST/USDT" || got[1] != "SECOND/USDT" {
		t.Fatalf("resolved symbols = %v, want [FIRST/USDT SECOND/USDT]", got)
	}

	// A trader without runtime dependencies has no catalog to resolve from.
	if err := (&Trader{}).FeedDataSeries(&orm.DataSeries{
		Source: "macro", Sid: 7, TimeFrame: "1d", Values: map[string]any{"signal": 3.0},
	}); err == nil || len(got) != 2 {
		t.Fatalf("trader without runtime resolved a series: err=%v got=%v", err, got)
	}
}

func TestTraderRuntimeAccountDispatchUsesOwnedConfig(t *testing.T) {
	oldAccounts := testAccounts
	testAccounts = map[string]*config.AccountConfig{"legacy-only": {}}
	t.Cleanup(func() { testAccounts = oldAccounts })

	const account = "runtime-only"
	const subKey = "macro:1:1d"
	strategies := engine.NewState()
	calls := 0
	strategies.SetInfoJobMap(account, subKey, &strat.StratJob{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnData: func(*strat.StratJob, *strat.DataEvent) { calls++ },
			},
		},
		DataHub: strat.NewDataHub(),
	})
	trader := newCompleteTraderForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.EnvProd), core.WithMode(core.ModeLive)), Config: config.NewSpec(&config.Config{
			Accounts: map[string]*config.AccountConfig{account: {}},
		})},

		Strategies: strategies,
	})

	evt := &orm.DataSeries{
		Source: "macro", Sid: 1, TimeFrame: "1d",
		Values: map[string]any{"value": 1.0},
	}
	if err := trader.feedDataOnlySeries(evt, &orm.Instrument{ID: 1, Symbol: "RUNTIME/USDT", Base: "RUNTIME", Quote: "USDT"}); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("runtime callback calls = %d, want 1", calls)
	}
}

func TestTraderTypedSeriesRejectsForeignAndMissingSymbols(t *testing.T) {
	runtimeSymbols := ormCatalog.NewCatalogForVenue("runtime")
	if err := runtimeSymbols.SetInstruments([]*orm.Instrument{{
		ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "RUNTIME/USDT", Base: "RUNTIME", Quote: "USDT",
	}}); err != nil {
		t.Fatal(err)
	}
	trader := newCompleteTraderForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{Symbols: runtimeSymbols},
	})

	foreign := &orm.DataSeries{
		Source: "macro", Sid: 7, TimeFrame: "1d",
		Ins: &orm.Instrument{ID: 7, Scope: "legacy", Kind: orm.KindSpot, Symbol: "LEGACY/USDT", Base: "LEGACY", Quote: "USDT"},
	}
	if err := trader.FeedDataSeries(foreign); err == nil {
		t.Fatal("typed Trader accepted a foreign symbol")
	}
	if err := trader.FeedDataSeries(&orm.DataSeries{Source: "macro", Sid: 8, TimeFrame: "1d"}); err == nil {
		t.Fatal("typed Trader fell back to the legacy symbol for a missing runtime SID")
	}
}

func TestTraderFeedsSpotReferenceDuringLinearBacktest(t *testing.T) {
	const (
		exchange  = "binance"
		account   = "default"
		timeframe = "1d"
	)
	spot := &orm.Instrument{ID: 71, Scope: exchange, Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	symbols := ormCatalog.NewCatalogForVenue(exchange)
	if err := symbols.SetInstruments([]*orm.Instrument{spot}); err != nil {
		t.Fatal(err)
	}
	env, err := ta.NewBarEnv(exchange, "", spot.Symbol, timeframe)
	if err != nil {
		t.Fatal(err)
	}
	now := int64(86400_000)
	clock := btime.NewClockState(true, nil)
	var roles []strat.DataRole
	strategies := engine.NewState()
	strategies.SetEnv(strat.Key(spot, timeframe), env)
	strategies.SetInfoJobMap(account, series.DataSubKey(orm.SeriesSourceKline, spot.ID, timeframe),
		&strat.StratJob{
			Ins: spot,
			Strat: &strat.TradeStrat{
				Handlers: strat.Handlers{
					OnData: func(_ *strat.StratJob, event *strat.DataEvent) {
						if event.Symbol == nil || event.Symbol.Kind != spot.Kind {
							t.Fatalf("reference delivered with wrong symbol: %+v", event.Symbol)
						}
						roles = append(roles, event.Role)
					},
				},
			},
			DataHub: strat.NewDataHub(),
		},
	)
	trader := newCompleteTraderForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: clock, Symbols: symbols, Markets: marketsForTest(banexg.MarketLinear), Config: config.NewSpec(&config.Config{
			Markets:  config.SingleMarket("crypto", "binance", banexg.MarketLinear),
			Accounts: map[string]*config.AccountConfig{account: {}},
		})},

		// one linear market on the venue: its spot instrument is outside the markets = reference data

		Strategies: strategies,
	})
	bar := func(warm bool) *orm.DataSeries {
		return orm.NewDataSeriesFromKline(spot, timeframe, &banexg.Kline{
			Time: now, Open: 100, High: 105, Low: 95, Close: 102, Volume: 10,
		}, nil, warm, true)
	}
	clock.SetTimeMS(now + 86400_000)
	if err := trader.FeedDataSeries(bar(true)); err != nil {
		t.Fatalf("spot reference warmup failed: %v", err)
	}
	now += 86400_000
	clock.SetTimeMS(now + 86400_000)
	if err := trader.FeedDataSeries(bar(false)); err != nil {
		t.Fatalf("spot reference bar failed: %v", err)
	}
	if len(roles) != 2 || roles[0] != strat.DataRoleInfo || roles[1] != strat.DataRoleInfo {
		t.Fatalf("reference roles = %v, want two info callbacks", roles)
	}
	if env.BarNum != 2 {
		t.Fatalf("reference environment has %d bars, want 2", env.BarNum)
	}
	if price := trader.runtime.Market.Prices.GetLastBarPriceAt(spot.ID); price != -1 {
		t.Fatalf("reference bar set a trading price of %v", price)
	}

	// A reference instrument is only a back-test kline reference: a live runtime rejects it.
	liveDeps := *trader.runtime
	liveDeps.Env = trader.runtime.Env.With(nil) // derive: the copy must not mutate the shared Env
	liveDeps.Core = core.NewStateWith(core.WithMode(core.ModeLive))
	liveTrader := Trader{runtime: &liveDeps}
	if _, err := liveTrader.ResolveDataSeriesSymbol(bar(true)); err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("spot reference in a live runtime returned %v, want InvalidSymbol", err)
	}
}
