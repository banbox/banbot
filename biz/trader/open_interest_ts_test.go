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

type oiSignalCapture struct {
	oi            float64
	oiValue       float64
	topLSPosRatio float64
	oiSeriesPrev  float64
	takerHas      bool
	takerRaw      any
	takerSeries   float64
}

var (
	registerOISubStratOnce sync.Once
	oiSubCaptureMu         sync.Mutex
	oiSubCaptured          []oiSignalCapture
)

func TestTSDataSubOpenInterestSignalAndNullSemantics(t *testing.T) {
	const symbol = "BTC/USDT:USDT"
	const baseMS = int64(1704067200000)
	const hourMS = int64(3600 * 1000)

	registerOISubStratOnce.Do(func() {
		strat.AddStratGroup("test_oi_sub", map[string]strat.FuncMakeStrat{
			"v1": func(_ *config.RunPolicyConfig) *strat.TradeStrat {
				return &strat.TradeStrat{
					Spec: strat.Spec{
						WarmupNum: 1,
					},
					Handlers: strat.Handlers{
						OnDataSubs: func(j *strat.StratJob) []*series.DataSub {
							return []*series.DataSub{{
								Source:    orm.SeriesSourceOpenInterest,
								Ins:       j.Ins,
								TimeFrame: "1h",
								WarmupNum: 1,
							}}
						},
						OnData: strat.RouteData(strat.DataHandlers{
							Custom: func(j *strat.StratJob, evt *strat.DataEvent) {
								if j.IsWarmUp || evt.IsWarmUp {
									return
								}
								rawTaker, hasTaker := evt.RawValue(orm.FieldTakerLSVolRatio)
								var prevOI float64
								if s := evt.Series(orm.FieldOpenInterest); s != nil {
									prevOI = s.Get(1)
								}
								var takerS float64
								if s := evt.Series(orm.FieldTakerLSVolRatio); s != nil {
									takerS = s.Get(0)
								}
								oiSubCaptureMu.Lock()
								oiSubCaptured = append(oiSubCaptured, oiSignalCapture{
									oi:            evt.Float64(orm.FieldOpenInterest),
									oiValue:       evt.Float64(orm.FieldOpenInterestValue),
									topLSPosRatio: evt.Float64(orm.FieldTopLSPosRatio),
									oiSeriesPrev:  prevOI,
									takerHas:      hasTaker,
									takerRaw:      rawTaker,
									takerSeries:   takerS,
								})
								oiSubCaptureMu.Unlock()
							},
						}),
					},
				}
			},
		})
	})

	oiSubCaptureMu.Lock()
	oiSubCaptured = nil
	oiSubCaptureMu.Unlock()

	spec, err := config.LoadSpec(&config.LoadOptions{
		NoDefault:  true,
		DataDir:    t.TempDir(),
		ConfigData: "config_version: 2\ntime_start: '20240101'\nmarkets: {crypto: {venue: binance, type: linear}}\npairs: ['BTC/USDT:USDT']\nbase_currency: USDT\nrun_policy:\n  - name: test_oi_sub:v1\n    run_timeframes: [1h]\n",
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
	btc := &orm.Instrument{ID: 301, Symbol: symbol, Scope: "binance", Kind: orm.KindPerp}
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

	// 1) Warmup OI bar [baseMS-1h, baseMS): populates ta.Series history without triggering live signal capture.
	if err := trader.FeedDataSeries(&orm.DataSeries{
		Source: orm.SeriesSourceOpenInterest, Sid: btc.ID, Ins: btc, TimeFrame: "1h",
		TimeMS: baseMS - hourMS, EndMS: baseMS, Closed: true, IsWarmUp: true,
		Values: map[string]any{
			orm.FieldOpenInterest:      10000.0,
			orm.FieldOpenInterestValue: 420_000_000.0,
			orm.FieldTopLSPosRatio:     1.20,
			orm.FieldTopLSAccRatio:     1.10,
			orm.FieldGlobalLSRatio:     0.95,
			orm.FieldTakerLSVolRatio:   1.02,
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 2) Live OI bar [baseMS, baseMS+1h) with OI surge and explicit NULL on taker_ls_vol_ratio.
	if err := trader.FeedDataSeries(&orm.DataSeries{
		Source: orm.SeriesSourceOpenInterest, Sid: btc.ID, Ins: btc, TimeFrame: "1h",
		TimeMS: baseMS, EndMS: baseMS + hourMS, Closed: true, IsWarmUp: false,
		Values: map[string]any{
			orm.FieldOpenInterest:      12500.0,
			orm.FieldOpenInterestValue: 550_000_000.0,
			orm.FieldTopLSPosRatio:     1.65,
			orm.FieldTopLSAccRatio:     1.30,
			orm.FieldGlobalLSRatio:     0.85,
			orm.FieldTakerLSVolRatio:   nil,
		},
	}); err != nil {
		t.Fatal(err)
	}

	oiSubCaptureMu.Lock()
	got := append([]oiSignalCapture(nil), oiSubCaptured...)
	oiSubCaptureMu.Unlock()
	if len(got) != 1 {
		t.Fatalf("expected 1 non-warmup Custom OI callback, got %d", len(got))
	}
	if math.Abs(got[0].oi-12500.0) > 1e-9 ||
		math.Abs(got[0].oiValue-550_000_000.0) > 1e-6 ||
		math.Abs(got[0].topLSPosRatio-1.65) > 1e-9 ||
		math.Abs(got[0].oiSeriesPrev-10000.0) > 1e-9 {
		t.Fatalf("unexpected OI signal values: %+v", got[0])
	}
	if !got[0].takerHas || got[0].takerRaw != nil || !math.IsNaN(got[0].takerSeries) {
		t.Fatalf("expected explicit NULL taker_ls_vol_ratio preserved as (nil, true) and Series NaN, got %+v", got[0])
	}
}
