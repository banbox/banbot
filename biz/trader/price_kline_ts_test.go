package trader

import (
	"context"
	"math"
	"sync"
	"testing"

	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	orderspkg "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

type priceKlineSignalCapture struct {
	source    string
	open      float64
	high      float64
	low       float64
	close     float64
	prevClose float64
}

var (
	registerPriceKlineStratOnce sync.Once
	priceKlineCaptureMu         sync.Mutex
	priceKlineCaptured          []priceKlineSignalCapture
)

func TestTSDataSubPremiumAndIndexKlineZeroLookahead(t *testing.T) {
	const symbol = "BTC/USDT:USDT"
	const baseMS = int64(1704067200000)
	const hourMS = int64(3600 * 1000)

	registerPriceKlineStratOnce.Do(func() {
		strat.AddStratGroup("test_basis_sub", map[string]strat.FuncMakeStrat{
			"v1": func(_ *config.RunPolicyConfig) *strat.TradeStrat {
				return &strat.TradeStrat{
					Spec: strat.Spec{
						WarmupNum: 1,
					},
					Handlers: strat.Handlers{
						OnDataSubs: func(j *strat.StratJob) []*series.DataSub {
							return []*series.DataSub{
								{
									Source:    orm.SeriesSourcePremiumKline,
									Ins:       j.Ins,
									TimeFrame: "1h",
									WarmupNum: 1,
								},
								{
									Source:    orm.SeriesSourceIndexKline,
									Ins:       j.Ins,
									TimeFrame: "1h",
									WarmupNum: 1,
								},
							}
						},
						OnData: strat.RouteData(strat.DataHandlers{
							Custom: func(j *strat.StratJob, evt *strat.DataEvent) {
								if j.IsWarmUp || evt.IsWarmUp {
									return
								}
								var prevC float64
								if s := evt.Series("close"); s != nil {
									prevC = s.Get(1)
								}
								priceKlineCaptureMu.Lock()
								priceKlineCaptured = append(priceKlineCaptured, priceKlineSignalCapture{
									source:    evt.Source,
									open:      evt.Float64("open"),
									high:      evt.Float64("high"),
									low:       evt.Float64("low"),
									close:     evt.Float64("close"),
									prevClose: prevC,
								})
								priceKlineCaptureMu.Unlock()
							},
						}),
					},
				}
			},
		})
	})

	priceKlineCaptureMu.Lock()
	priceKlineCaptured = nil
	priceKlineCaptureMu.Unlock()

	spec, err := config.LoadSpec(&config.LoadOptions{
		NoDefault:  true,
		DataDir:    t.TempDir(),
		ConfigData: "config_version: 2\ntime_start: '20240101'\nmarkets: {crypto: {venue: binance, type: linear}}\npairs: ['BTC/USDT:USDT']\nbase_currency: USDT\nrun_policy:\n  - name: test_basis_sub:v1\n    run_timeframes: [1h]\n",
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := spec.ForRuntime()
	if err != nil {
		t.Fatal(err)
	}

	coreState, _ := core.NewState(context.Background())
	t.Cleanup(coreState.Close)
	coreState.SetMode(core.ModeBacktest)
	symbols := catalog.NewCatalogWithAllocatorForVenue(catalog.NewSIDAllocator(), "binance")
	btc := &orm.Instrument{ID: 401, Symbol: symbol, Scope: "binance", Kind: orm.KindPerp}
	if err := symbols.CacheChecked(btc); err != nil {
		t.Fatal(err)
	}
	coreState.SetPairs([]int32{btc.ID}, nil)

	strategies := engine.NewState()
	orders := ormo.NewOrderState()
	trading := biz.NewTradingState()
	clock := btime.NewClockState(true, nil)
	mockExg := exgvenue.AsBanExchange(&banexg.Exchange{
		ExgInfo: &banexg.ExgInfo{
			ID:         "binance",
			MarketType: banexg.MarketLinear,
		},
		MarketStore: banexg.MarketStore{Markets: banexg.MarketMap{
			symbol: {ID: "BTCUSDT", Symbol: symbol, Type: banexg.MarketLinear, Linear: true, Swap: true, Contract: true},
		}},
	})
	market := marketstate.NewMarketState()
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: coreState, Clock: clock, Config: snap, Symbols: symbols, Markets: marketsTyped(mockExg, banexg.MarketLinear)},

		Market:     market,
		Batch:      engine.NewBatchState(),
		Strategies: strategies,
		Orders:     orders,
		Trading:    trading,

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"default": {}}),

		DefaultAccount: "default",
	}
	if err := BindRuntimeDeps(deps); err != nil {
		t.Fatal(err)
	}
	mgr := &orderspkg.SimBroker{EntryGate: orderspkg.EntryGate{Account: "default"}}
	mgr.BindRuntimeDeps(deps)
	trading.SetOrderManager("default", mgr)

	tfScores := map[int32]map[string]float64{btc.ID: {"1h": 1.0}}
	if _, _, err := strategies.LoadJobs([]*orm.Instrument{btc}, tfScores, orders); err != nil {
		t.Fatal(err)
	}
	trader, err := NewTrader(deps)
	if err != nil {
		t.Fatal(err)
	}

	// 1) Warmup bars [baseMS-1h, baseMS) for premium_kline (negative basis) & index_kline:
	if err := trader.FeedDataSeries(&orm.DataSeries{
		Source: orm.SeriesSourcePremiumKline, Sid: btc.ID, Ins: btc, TimeFrame: "1h",
		TimeMS: baseMS - hourMS, EndMS: baseMS, Closed: true, IsWarmUp: true,
		Values: map[string]any{"open": -0.0010, "high": -0.0005, "low": -0.0018, "close": -0.0015},
	}); err != nil {
		t.Fatal(err)
	}
	if err := trader.FeedDataSeries(&orm.DataSeries{
		Source: orm.SeriesSourceIndexKline, Sid: btc.ID, Ins: btc, TimeFrame: "1h",
		TimeMS: baseMS - hourMS, EndMS: baseMS, Closed: true, IsWarmUp: true,
		Values: map[string]any{"open": 42000.0, "high": 42100.0, "low": 41900.0, "close": 42050.0},
	}); err != nil {
		t.Fatal(err)
	}

	// 2) Live bars [baseMS, baseMS+1h):
	if err := trader.FeedDataSeries(&orm.DataSeries{
		Source: orm.SeriesSourcePremiumKline, Sid: btc.ID, Ins: btc, TimeFrame: "1h",
		TimeMS: baseMS, EndMS: baseMS + hourMS, Closed: true, IsWarmUp: false,
		Values: map[string]any{"open": -0.0015, "high": -0.0002, "low": -0.0027, "close": -0.0008},
	}); err != nil {
		t.Fatal(err)
	}
	if err := trader.FeedDataSeries(&orm.DataSeries{
		Source: orm.SeriesSourceIndexKline, Sid: btc.ID, Ins: btc, TimeFrame: "1h",
		TimeMS: baseMS, EndMS: baseMS + hourMS, Closed: true, IsWarmUp: false,
		Values: map[string]any{"open": 42050.0, "high": 42300.0, "low": 42010.0, "close": 42220.0},
	}); err != nil {
		t.Fatal(err)
	}

	priceKlineCaptureMu.Lock()
	got := append([]priceKlineSignalCapture(nil), priceKlineCaptured...)
	priceKlineCaptureMu.Unlock()
	if len(got) != 2 {
		t.Fatalf("expected 2 non-warmup Custom callbacks (premium_kline + index_kline), got %d", len(got))
	}
	if got[0].source != orm.SeriesSourcePremiumKline ||
		math.Abs(got[0].low - -0.0027) > 1e-9 ||
		math.Abs(got[0].close - -0.0008) > 1e-9 ||
		math.Abs(got[0].prevClose - -0.0015) > 1e-9 {
		t.Fatalf("unexpected premium_kline callback capture: %+v", got[0])
	}
	if got[1].source != orm.SeriesSourceIndexKline ||
		math.Abs(got[1].close-42220.0) > 1e-6 ||
		math.Abs(got[1].prevClose-42050.0) > 1e-6 {
		t.Fatalf("unexpected index_kline callback capture: %+v", got[1])
	}
}
