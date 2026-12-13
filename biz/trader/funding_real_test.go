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

// Stored funding_rate rows settle bilaterally through the account ledger: at each settlement time the open
// position pays (long, positive rate) or receives rate x notional at the mark, the cash moves in the ledger and
// the amount is attributed to the order (OrderLedger.Funding, part of its profit; fees are untouched). A
// position opened at a settlement time is not charged for it. Without stored rows the constant-rate
// approximation (bt_funding_apr) applies.
func TestTSBacktestRealFundingSettlementBilateralAndFallback(t *testing.T) {
	const symbol = "BTC/USDT:USDT"
	const fallbackSymbol = "ETH/USDT:USDT"
	const baseMS = int64(1704067200000)
	const stepMS = int64(8 * 3600 * 1000)
	const hourMS = int64(3600 * 1000)
	const fee = 0.5 // 0.05% of the 1000 notional, on each leg

	// run holds 10 units at 100 (notional 1000) from enterMS until the bar that starts at exitMS, where the
	// position is closed after the settlements due at exitMS were applied.
	run := func(t *testing.T, sym string, short bool, enterMS, exitMS int64) (*ormo.InOutOrder, *ledgerRig) {
		t.Helper()
		btc := ledgerInsForTest(101, symbol, orm.KindPerp)
		eth := ledgerInsForTest(102, fallbackSymbol, orm.KindPerp)
		btc.Taker, eth.Taker = 0.0005, 0.0005
		rig := newLedgerRigForTest(t, &config.Config{BTFundingApr: 36.5, Leverage: 2}, btc, eth)
		rig.mgr.FundingRepo = &stubBizFundingRepo{rows: map[int32][]*orm.DataRecord{
			btc.ID: {
				// Settlement at baseMS + 8h: +0.1%
				{Sid: btc.ID, TimeMS: baseMS, EndMS: baseMS + stepMS, Closed: true, Values: map[string]any{"rate": 0.001}},
				// Settlement at baseMS + 16h: -0.25%
				{Sid: btc.ID, TimeMS: baseMS + stepMS, EndMS: baseMS + 2*stepMS, Closed: true, Values: map[string]any{"rate": -0.0025}},
			},
		}}
		ins := btc
		if sym == fallbackSymbol {
			ins = eth
		}
		rig.at(enterMS, ins, 100)
		od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "funding", Short: short, Amount: 10})
		od.EnterAt = enterMS
		// the mark of the instrument before the settlement, then the bar that starts at the exit time
		if err := rig.bar(ins, "1h", enterMS, hourMS, 100, 100, 100, 100); err != nil {
			t.Fatal(err)
		}
		if err := rig.bar(ins, "1h", exitMS, hourMS, 100, 100, 100, 100); err != nil {
			t.Fatal(err)
		}
		rig.close(t, ins, 100, od)
		if od.Status != ormo.InOutStatusFullExit {
			t.Fatalf("order not closed: status=%d", od.Status)
		}
		return od, rig
	}
	check := func(name string, od *ormo.InOutOrder, rig *ledgerRig, wantFunding float64, wantMode string) {
		t.Helper()
		ledger := od.Ledger()
		if ledger == nil {
			t.Fatalf("%s: order has no ledger terms", name)
		}
		// OrderLedger.Funding is what the order received; the "funding" info is what it paid
		if math.Abs(ledger.Funding-wantFunding) > 1e-9 || math.Abs(od.GetInfoFloat64("funding")+wantFunding) > 1e-9 {
			t.Fatalf("%s: ledger funding=%v info=%v, want %v and %v", name, ledger.Funding, od.GetInfoFloat64("funding"), wantFunding, -wantFunding)
		}
		if got := od.GetInfoString("funding_mode"); got != wantMode {
			t.Fatalf("%s: funding_mode=%q, want %q", name, got, wantMode)
		}
		if math.Abs(od.Enter.FeeQuote-fee) > 1e-9 || math.Abs(od.Exit.FeeQuote-fee) > 1e-9 {
			t.Fatalf("%s: fees enter=%v exit=%v, want %v each (funding is not a fee)", name, od.Enter.FeeQuote, od.Exit.FeeQuote, fee)
		}
		if want := wantFunding - 2*fee; math.Abs(od.Profit-want) > 1e-9 {
			t.Fatalf("%s: profit=%v, want %v", name, od.Profit, want)
		}
		if got := rig.cash("USDT"); math.Abs(got-(10_000+od.Profit)) > 1e-9 {
			t.Fatalf("%s: cash=%v, want initial + profit = %v", name, got, 10_000+od.Profit)
		}
	}

	// 1. Long crossing the +0.001 settlement at baseMS+8h (entered after baseMS): pays 1.0
	od, rig := run(t, symbol, false, baseMS+1000, baseMS+stepMS)
	check("long +rate", od, rig, -1.0, "real")
	// 2. Short crossing the same settlement: receives 1.0
	od, rig = run(t, symbol, true, baseMS+1000, baseMS+stepMS)
	check("short +rate", od, rig, 1.0, "real")
	// 3. Long entered at baseMS+8h (that settlement is not charged) crossing -0.0025 at baseMS+16h: receives 2.5
	od, rig = run(t, symbol, false, baseMS+stepMS, baseMS+2*stepMS)
	check("long -rate", od, rig, 2.5, "real")
	// 4. Short crossing -0.0025 at baseMS+16h: pays 2.5
	od, rig = run(t, symbol, true, baseMS+stepMS, baseMS+2*stepMS)
	check("short -rate", od, rig, -2.5, "real")
	// 5. A position held across both settlements nets them: -1.0 + 2.5
	od, rig = run(t, symbol, false, baseMS+1000, baseMS+2*stepMS)
	check("long both", od, rig, 1.5, "real")

	// 6. Fallback: ETH has no stored funding_rate rows -> approximation, 10 days @ 36.5% APR on 1000 = 10.0 paid
	const dayMS = int64(86400 * 1000)
	// (the last bar starts one hour before the close, so the position is held for exactly ten days)
	od, rig = run(t, fallbackSymbol, false, baseMS, baseMS+10*dayMS-hourMS)
	check("fallback", od, rig, -10.0, "approx")
}

var (
	registerFundingSubStratOnce sync.Once
	fundingSubObservedMu        sync.Mutex
	fundingSubObservedRates     []float64
)

func TestTSDataSubFundingRateSignalAndStreamedRecording(t *testing.T) {
	const symbol = "BTC/USDT:USDT"
	const baseMS = int64(1704067200000)
	const stepMS = int64(8 * 3600 * 1000)

	registerFundingSubStratOnce.Do(func() {
		strat.AddStratGroup("test_funding_sub", map[string]strat.FuncMakeStrat{
			"v1": func(_ *config.RunPolicyConfig) *strat.TradeStrat {
				return &strat.TradeStrat{
					Spec: strat.Spec{
						WarmupNum: 1,
					},
					Handlers: strat.Handlers{
						OnDataSubs: func(j *strat.StratJob) []*series.DataSub {
							return []*series.DataSub{{
								Source:    orm.SeriesSourceFundingRate,
								Ins:       j.Ins,
								TimeFrame: "8h",
							}}
						},
						OnData: func(j *strat.StratJob, evt *strat.DataEvent) {
							if !j.IsWarmUp {
								if _, ok := evt.RawValue("rate"); ok {
									fundingSubObservedMu.Lock()
									fundingSubObservedRates = append(fundingSubObservedRates, evt.Float64("rate"))
									fundingSubObservedMu.Unlock()
								}
							}
						},
					},
				}
			},
		})
	})
	fundingSubObservedMu.Lock()
	fundingSubObservedRates = nil
	fundingSubObservedMu.Unlock()

	spec, err := config.LoadSpec(&config.LoadOptions{
		NoDefault:  true,
		DataDir:    t.TempDir(),
		ConfigData: "config_version: 2\ntime_start: '20240101'\nmarkets: {crypto: {venue: binance, type: linear}}\npairs: ['BTC/USDT:USDT']\nbase_currency: USDT\nrun_policy:\n  - name: test_funding_sub:v1\n    run_timeframes: [1h]\n",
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
	btc := &orm.Instrument{ID: 201, Symbol: symbol, Scope: "binance", Kind: orm.KindPerp}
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

	// Feed warmup event (should NOT record in fundingSubObservedRates or OrderMgr streamed funding).
	if err := trader.FeedDataSeries(&orm.DataSeries{
		Source: orm.SeriesSourceFundingRate, Sid: btc.ID, Ins: btc, TimeFrame: "8h",
		TimeMS: baseMS - stepMS, EndMS: baseMS, Closed: true, IsWarmUp: true,
		Values: map[string]any{"rate": 0.0009},
	}); err != nil {
		t.Fatal(err)
	}
	// Feed live backtest event at baseMS + 8h.
	if err := trader.FeedDataSeries(&orm.DataSeries{
		Source: orm.SeriesSourceFundingRate, Sid: btc.ID, Ins: btc, TimeFrame: "8h",
		TimeMS: baseMS, EndMS: baseMS + stepMS, Closed: true, IsWarmUp: false,
		Values: map[string]any{"rate": -0.0004},
	}); err != nil {
		t.Fatal(err)
	}

	fundingSubObservedMu.Lock()
	gotRates := append([]float64(nil), fundingSubObservedRates...)
	fundingSubObservedMu.Unlock()
	if len(gotRates) != 1 || math.Abs(gotRates[0]+0.0004) > 1e-12 {
		t.Fatalf("expected strategy OnData to observe [-0.0004], got %v", gotRates)
	}
	pts, hasReal := mgr.SymbolFundingPoints(btc.ID)
	if !hasReal || len(pts) != 1 || pts[0].AtMS != baseMS+stepMS || math.Abs(pts[0].Rate+0.0004) > 1e-12 {
		t.Fatalf("expected OrderMgr to record streamed funding point, got %+v (hasReal=%v)", pts, hasReal)
	}
}
