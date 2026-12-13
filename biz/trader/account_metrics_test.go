package trader

import (
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/strat/engine"

	"context"
	"math"
	"testing"

	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/testkit"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"

	ta "github.com/banbox/banta"
)

type riskSizingMockExchange struct {
	banexg.BanExchange
	markets map[string]*banexg.Market
}

func newRiskSizingMockExchange(marketType string, symbols ...string) *riskSizingMockExchange {
	markets := make(map[string]*banexg.Market, len(symbols))
	for _, sym := range symbols {
		base, quote, settle, _ := core.SplitSymbol(sym)
		isContract := banexg.IsContract(marketType)
		markets[sym] = &banexg.Market{
			ID:           sym,
			Symbol:       sym,
			Base:         base,
			Quote:        quote,
			Settle:       settle,
			Type:         marketType,
			Spot:         !isContract,
			Swap:         isContract,
			Linear:       marketType == banexg.MarketLinear,
			Contract:     isContract,
			ContractSize: 1,
			Precision: &banexg.Precision{
				Amount:     0.001,
				Price:      0.01,
				ModeAmount: banexg.PrecModeTickSize,
				ModePrice:  banexg.PrecModeTickSize,
			},
			Limits: banexg.MarketLimits{
				Amount: banexg.LimitRange{Min: 0.001, Max: 1_000_000},
				Cost:   banexg.LimitRange{Min: 5, Max: 10_000_000},
			},
		}
	}
	ex := exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "binance", MarketType: marketType}, MarketStore: banexg.MarketStore{Markets: markets}})
	return &riskSizingMockExchange{BanExchange: ex, markets: markets}
}

func (e *riskSizingMockExchange) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	if m, ok := e.markets[symbol]; ok {
		return m, nil
	}
	return nil, errs.NewMsg(errs.CodeSymbolInvalid, "market not found: %s", symbol)
}

func (e *riskSizingMockExchange) PrecAmount(m *banexg.Market, amount float64) (float64, *errs.Error) {
	return math.Floor(amount*1000+1e-9) / 1000, nil
}

func (e *riskSizingMockExchange) PrecPrice(m *banexg.Market, price float64) (float64, *errs.Error) {
	return math.Round(price*100) / 100, nil
}

func (e *riskSizingMockExchange) PrecCost(m *banexg.Market, cost float64) (float64, *errs.Error) {
	return math.Round(cost*100) / 100, nil
}

func (e *riskSizingMockExchange) CalculateFee(symbol, odType, side string, amount, price float64, isMaker bool, params map[string]interface{}) (*banexg.Fee, *errs.Error) {
	_, quote, settle, _ := core.SplitSymbol(symbol)
	ccy := quote
	if settle != "" {
		ccy = settle
	}
	return &banexg.Fee{Currency: ccy, Cost: 0, QuoteCost: 0}, nil
}

func (e *riskSizingMockExchange) CalcMaintMargin(_ string, cost float64) (float64, *errs.Error) {
	return cost * 0.005, nil
}

func makeKlineEvent(exs *orm.Instrument, tf string, timeMS int64, o, h, l, c, v float64) *orm.DataSeries {
	return &orm.DataSeries{
		Source:    orm.SeriesSourceKline,
		Sid:       exs.ID,
		Ins:       exs,
		TimeFrame: tf,
		TimeMS:    timeMS,
		EndMS:     timeMS + 3600_000,
		Values: map[string]any{
			"open":       o,
			"high":       h,
			"low":        l,
			"close":      c,
			"volume":     v,
			"quote":      c * v,
			"buy_volume": v * 0.5,
			"trade_num":  int64(100),
		},
	}
}

func TestStratJobAccountMetricsCompoundingAndSameStepMultiSymbol(t *testing.T) {
	const (
		symA = "BTC/USDT:USDT"
		symB = "ETH/USDT:USDT"
		tf   = "1h"
	)

	coreState, err := core.NewState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coreState.Close)
	coreState.SetMode(core.ModeBacktest)
	coreState.SetCheckWallets(true)

	clock := btime.NewClockState(true, nil)
	baseMS := int64(1_700_000_000_000 / 3600_000 * 3600_000)
	clock.SetTimeMS(baseMS)

	ex := newRiskSizingMockExchange(banexg.MarketLinear, symA, symB)
	market := marketstate.NewMarketState()
	symbols := catalog.NewCatalogForVenue("binance")
	exsA := ledgerInsForTest(101, symA, orm.KindPerp)
	exsB := ledgerInsForTest(102, symB, orm.KindPerp)
	if setErr := symbols.SetInstruments([]*orm.Instrument{exsA, exsB}); setErr != nil {
		t.Fatal(setErr)
	}

	const stratName = "ts02_test:compound_same_step"
	type obs struct {
		eq, ava, dd float64
		cost        float64
	}
	observedB := make(map[int64]obs)
	observedA := make(map[int64]obs)

	strat.RegisterStrategy(stratName, func(pol *config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{
				WarmupNum:    0,
				EachMaxLong:  2,
				EachMaxShort: 2,
			},
			Handlers: strat.Handlers{
				OnData: strat.RouteData(strat.DataHandlers{
					Main: func(s *strat.StratJob, d *strat.DataEvent) {
						barIdx := (d.TimeMS - baseMS) / 3600_000
						rec := obs{
							eq:  s.Wallet().Equity(),
							ava: s.Wallet().Available(),
							dd:  s.Wallet().Drawdown(),
						}
						if s.Ins.Symbol == symA {
							if barIdx == 0 {
								// Open BTC long with RiskRate=0.02 (2% of 10000 = $200 risk), SL distance = 10% (100 on 1000) => LegalCost = 2000, TakeProfit = 2000 (+100%, +$2000 profit).
								req := &strat.EnterReq{Tag: "btc_long", RiskRate: 0.02, StopLossVal: 100, TakeProfit: 2000}
								if oErr := s.Orders().Open(req); oErr != nil {
									t.Errorf("BTC OpenOrder bar 0 fail: %v", oErr)
								}
								rec.cost = req.LegalCost
							}
							observedA[barIdx] = rec
						} else if s.Ins.Symbol == symB {
							if barIdx == 0 {
								// Also open a small ETH long on bar 0 so multi-symbol open PnL coexists with BTC!
								req := &strat.EnterReq{Tag: "eth_hold", LegalCost: 1000, StopLossVal: 20}
								if oErr := s.Orders().Open(req); oErr != nil {
									t.Errorf("ETH OpenOrder bar 0 fail: %v", oErr)
								}
								rec.cost = req.LegalCost
							} else if barIdx == 3 {
								// At bar 3, BTC just hit TakeProfit (+2000 realized into wallet) in the SAME timestep!
								// ETH sizes a new order with RiskRate=0.02, SL distance=10% => LegalCost must reflect compounded equity without double-counting BTC's old cached UnrealizedPOL!
								req := &strat.EnterReq{Tag: "eth_compound", RiskRate: 0.02, StopLossVal: 10}
								if oErr := s.Orders().Open(req); oErr != nil {
									t.Errorf("ETH OpenOrder bar 3 fail: %v", oErr)
								}
								rec.cost = req.LegalCost
							}
							observedB[barIdx] = rec
						}
					},
				}),
			},
		}
	})

	cfg := &config.Config{
		Name:          "ts02-bt",
		BaseCurrency:  "USDT",
		Markets:       config.SingleMarket("crypto", "binance", banexg.MarketLinear),
		Leverage:      5,
		StakeAmount:   100,
		OpenVolRate:   1,
		WalletAmounts: map[string]float64{"USDT": 10000},
		RunTimeframes: []string{tf},
		Accounts:      map[string]*config.AccountConfig{"default": {Leverage: 5}},
		Policies:      []*config.RunPolicyConfig{{Name: stratName, RunTimeframes: []string{tf}}},
	}
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: coreState, Clock: clock, Config: config.NewSpec(cfg), Symbols: symbols, Markets: marketsTyped(ex, banexg.MarketLinear)},

		Market:     market,
		Batch:      engine.NewBatchState(),
		Strategies: engine.NewState(),
		Orders:     ormo.NewOrderState(),
		Trading:    biz.NewTradingState(),

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"default": {Leverage: 5}}),

		DefaultAccount: "default",
	}
	if bindErr := BindRuntimeDeps(deps); bindErr != nil {
		t.Fatalf("BindRuntimeDeps fail: %v", bindErr)
	}
	deps.Orders.SetTask("default", &ormo.BotTask{ID: 1})
	wallets := biz.InitFakeWallets(deps)
	orders.InitSimOrderMgr(deps, func(*ormo.InOutOrder, bool) {}, false)

	envA, _ := ta.NewBarEnv("binance", banexg.MarketLinear, symA, tf)
	envB, _ := ta.NewBarEnv("binance", banexg.MarketLinear, symB, tf)
	deps.Strategies.SetEnv(strat.Key(exsA, tf), envA)
	deps.Strategies.SetEnv(strat.Key(exsB, tf), envB)

	stgy := deps.Strategies.NewStrategy(cfg.Policies[0])
	jobA := &strat.StratJob{
		Strat: stgy, Env: envA, DataHub: strat.NewDataHub(), Ins: exsA,
		TimeFrame: tf, Account: "default", TPMaxs: map[int64]float64{},
		CloseLong: true, CloseShort: true, ExgStopLoss: true, ExgTakeProfit: true,
	}
	jobB := &strat.StratJob{
		Strat: stgy, Env: envB, DataHub: strat.NewDataHub(), Ins: exsB,
		TimeFrame: tf, Account: "default", TPMaxs: map[int64]float64{},
		CloseLong: true, CloseShort: true, ExgStopLoss: true, ExgTakeProfit: true,
	}
	engine.Of(jobA).BindRuntimeState(deps.Strategies, deps.Core, deps.Clock)
	engine.Of(jobB).BindRuntimeState(deps.Strategies, deps.Core, deps.Clock)
	deps.Strategies.SetJobMap("default", strat.Key(exsA, tf), map[string]*strat.StratJob{stgy.Name: jobA})
	deps.Strategies.SetJobMap("default", strat.Key(exsB, tf), map[string]*strat.StratJob{stgy.Name: jobB})
	coreState.SetOrderMatchEnabled(tf, true)

	trader, trErr := NewTrader(deps)
	if trErr != nil {
		t.Fatal(trErr)
	}

	feedStep := func(idx int64, oA, hA, lA, cA, oB, hB, lB, cB float64) {
		tMS := baseMS + idx*3600_000
		clock.SetTimeMS(tMS + 3600_000)
		if fErr := trader.FeedDataSeries(makeKlineEvent(exsA, tf, tMS, oA, hA, lA, cA, 10000)); fErr != nil {
			t.Fatalf("step %d BTC feed fail: %v", idx, fErr)
		}
		if fErr := trader.FeedDataSeries(makeKlineEvent(exsB, tf, tMS, oB, hB, lB, cB, 10000)); fErr != nil {
			t.Fatalf("step %d ETH feed fail: %v", idx, fErr)
		}
	}

	// Bar 0: initial equity=10000; BTC queues 2000 notional (2 BTC @ 1000), ETH queues 1000 notional (10 ETH @ 100).
	feedStep(0, 1000, 1000, 1000, 1000, 100, 100, 100, 100)
	if math.Abs(observedA[0].eq-10000) > 1e-9 || math.Abs(observedA[0].ava-10000) > 1e-9 || observedA[0].dd != 0 {
		t.Fatalf("bar 0 BTC metrics = %+v, want eq=10000 ava=10000 dd=0", observedA[0])
	}
	if math.Abs(observedA[0].cost-2000) > 1e-9 {
		t.Fatalf("bar 0 BTC RiskRate LegalCost = %v, want 2000", observedA[0].cost)
	}

	// Bar 1 (flat): BTC fills at exact 1000 (2 BTC), ETH fills at exact 100 (10 ETH). Margins frozen: 400 + 200 = 600.
	feedStep(1, 1000, 1000, 1000, 1000, 100, 100, 100, 100)
	if math.Abs(observedB[1].eq-10000) > 1e-6 || math.Abs(observedB[1].ava-9400) > 1e-6 {
		t.Fatalf("bar 1 ETH metrics after flat fill = %+v, want eq=10000 ava=9400", observedB[1])
	}

	// Bar 2: BTC rises to 1500 (+1000 unrealized PnL); ETH stays 100 (0 PnL).
	feedStep(2, 1000, 1500, 1000, 1500, 100, 100, 100, 100)
	if math.Abs(observedB[2].eq-11000) > 1e-6 {
		t.Fatalf("bar 2 ETH observed equity = %v, want 11000", observedB[2].eq)
	}
	if observedB[2].ava >= 11000 || observedB[2].ava <= 0 {
		t.Fatalf("bar 2 available balance = %v, expected positive free margin < equity", observedB[2].ava)
	}

	// Bar 3: BTC hits TakeProfit=2000 (+2000 realized PnL -> settled cash becomes 12000)!
	// Deliberately poison wallets.Items["USDT"].UnrealizedPOL before feeding bar 3 to prove stale cache is never double-counted!
	wallets.Items["USDT"].UnrealizedPOL = 9999
	feedStep(3, 1500, 2050, 1500, 2000, 100, 100, 100, 100)
	if math.Abs(observedB[3].eq-12000) > 1e-6 {
		t.Fatalf("bar 3 same-step ETH equity = %v, want 12000 (no double-counting)", observedB[3].eq)
	}
	// ETH RiskRate=0.02, SL=10 on 100 (10%) => LegalCost = (12000 * 0.02) / 0.10 = 2400 (compounded from 2000 -> 2400!).
	if math.Abs(observedB[3].cost-2400) > 1e-6 {
		t.Fatalf("bar 3 compounded ETH LegalCost = %v, want 2400", observedB[3].cost)
	}
	if observedB[3].dd != 0 {
		t.Fatalf("bar 3 drawdown at new peak = %v, want 0", observedB[3].dd)
	}

	// Bar 4 (flat): ETH fills the 2400 order at exact 100 (total 10 + 24 = 34 ETH @ 100).
	feedStep(4, 2000, 2000, 2000, 2000, 100, 100, 100, 100)

	// Bar 5: ETH rises to 110 => unrealized +340 => peak equity reaches 12340!
	feedStep(5, 2000, 2000, 2000, 2000, 100, 110, 100, 110)
	if math.Abs(observedB[5].eq-12340) > 1e-6 || observedB[5].dd != 0 {
		t.Fatalf("bar 5 peak metrics = %+v, want eq=12340 dd=0", observedB[5])
	}

	// Bar 6: ETH drops to 95 => 34 * (95 - 100) = -170 unrealized => equity = 12000 - 170 = 11830.
	// Drawdown from peak 12340 = (12340 - 11830) / 12340.
	feedStep(6, 2000, 2000, 2000, 2000, 110, 110, 95, 95)
	wantDD := (12340.0 - 11830.0) / 12340.0
	if math.Abs(observedB[6].eq-11830) > 1e-6 {
		t.Fatalf("bar 6 equity = %v, want 11830", observedB[6].eq)
	}
	if math.Abs(observedB[6].dd-wantDD) > 1e-9 {
		t.Fatalf("bar 6 drawdown = %.12f, want %.12f", observedB[6].dd, wantDD)
	}
}

func TestStratJobAccountMetricsLiveSpotAndSharedAccount(t *testing.T) {
	// 1) Live contract wallet via UpdateWalletByBalances.
	t.Run("LiveContractWallet", func(t *testing.T) {
		coreState, coreErr := core.NewState(nil)
		if coreErr != nil {
			t.Fatal(coreErr)
		}
		defer coreState.Close()
		coreState.SetMode(core.ModeLive)
		coreState.SetEnv(core.EnvProd)

		deps := completeTraderDepsForTest(&biz.RuntimeDeps{
			Env: &rtenv.Env{Core: coreState},
		})
		wallet := deps.Trading.Wallet("default")
		biz.BindWalletOf(wallet, deps)

		account.UpdateWalletByBalancesWithRuntime(wallet, &banexg.Balances{
			Assets: map[string]*banexg.Asset{
				"USDT": {Code: "USDT", Free: 7000, Used: 3000, UPol: 500, Total: 10000},
			},
		})

		job := &strat.StratJob{Account: "default", Strat: &strat.TradeStrat{
			Spec: strat.Spec{
				Name: "live",
			},
		}}
		engine.Of(job).BindRuntimeState(deps.Strategies, deps.Core, deps.Clock)

		if eq, ava, dd := job.Wallet().Equity(), job.Wallet().Available(), job.Wallet().Drawdown(); math.Abs(eq-10500) > 1e-9 || math.Abs(ava-7000) > 1e-9 || dd != 0 {
			t.Fatalf("live initial metrics = (%v, %v, %v), want (10500, 7000, 0)", eq, ava, dd)
		}

		account.UpdateWalletByBalancesWithRuntime(wallet, &banexg.Balances{
			Assets: map[string]*banexg.Asset{
				"USDT": {Code: "USDT", Free: 6500, Used: 3000, UPol: -500, Total: 9500},
			},
		})
		wantDD := (10500.0 - 9000.0) / 10500.0
		if eq, ava, dd := job.Wallet().Equity(), job.Wallet().Available(), job.Wallet().Drawdown(); math.Abs(eq-9000) > 1e-9 || math.Abs(ava-6500) > 1e-9 || math.Abs(dd-wantDD) > 1e-9 {
			t.Fatalf("live drawdown metrics = (%v, %v, %v), want (9000, 6500, %v)", eq, ava, dd, wantDD)
		}
	})

	// 2) Spot wallet does not double-count base coin or treat held spot position as available cash.
	t.Run("SpotBacktestWallet", func(t *testing.T) {
		coreState, coreErr := core.NewState(nil)
		if coreErr != nil {
			t.Fatal(coreErr)
		}
		defer coreState.Close()
		coreState.SetMode(core.ModeBacktest)

		clock := btime.NewClockState(true, nil)
		clock.SetTimeMS(1_700_000_000_000)
		market := marketstate.NewMarketState()
		ex := newRiskSizingMockExchange(banexg.MarketSpot, "BTC/USDT")

		// a simulated account lives on its ledger: a base currency and the traded instrument's facts
		btc := ledgerInsForTest(1, "BTC/USDT", orm.KindSpot)
		market.Prices.SetBarPriceAt(clock.TimeMS(), btc, 7000)
		symbols := catalog.NewCatalogForVenue("binance")
		if setErr := symbols.SetInstruments([]*orm.Instrument{btc}); setErr != nil {
			t.Fatal(setErr)
		}
		deps := completeTraderDepsForTest(&biz.RuntimeDeps{
			Env: &rtenv.Env{Core: coreState, Clock: clock, Symbols: symbols, Config: config.NewSpec(&config.Config{BaseCurrency: "USDT",
				Accounts: map[string]*config.AccountConfig{"default": {}}}), Markets: marketsTyped(ex, banexg.MarketSpot)},

			Market: market,
		})
		wallet := deps.Trading.Wallet("default")
		biz.BindWalletOf(wallet, deps)
		// 10000 USDT, of which 6000 bought the 1 BTC the open order below holds: 4000 USDT cash + 1 BTC
		wallet.SetWallets(map[string]float64{"USDT": 10000})
		ledger := wallet.Ledger()
		if ledger == nil {
			t.Fatal("simulated spot account has no ledger")
		}
		li, liErr := ledger.Instrument(btc.ID)
		if liErr != nil {
			t.Fatal(liErr)
		}
		if _, fErr := ledger.FillEntry(li, "1/in", true, int64(math.Round(1/li.Step)), 6000, 1, false, clock.TimeMS()-60_000); fErr != nil {
			t.Fatal(fErr)
		}
		ledger.Ver++

		// Open spot long holding 1 BTC bought at 6000 (now worth 7000).
		deps.Orders.SetTask("default", &ormo.BotTask{ID: 1})
		od := &ormo.InOutOrder{
			IOrder: &ormo.IOrder{
				ID: 1, TaskID: 1, Sid: int64(btc.ID), Symbol: "BTC/USDT", Status: ormo.InOutStatusFullEnter,
				Profit: 1000, EnterAt: clock.TimeMS() - 60_000,
			},
			Enter: &ormo.ExOrder{Enter: true, Amount: 1, Filled: 1, Average: 6000, Status: ormo.OdStatusClosed},
		}
		od.BindState(deps.Orders)
		if sErr := od.Save(context.Background()); sErr != nil {
			t.Fatal(sErr)
		}

		job := &strat.StratJob{Account: "default", Strat: &strat.TradeStrat{
			Spec: strat.Spec{
				Name: "spot",
			},
		}}
		engine.Of(job).BindRuntimeState(deps.Strategies, deps.Core, deps.Clock)

		// Equity = 4000 USDT + 1 BTC * 7000 = 11000 (order Profit=+1000 is NOT double-counted).
		// AvailableBalance = 4000 USDT (the 1 BTC held by open spot order is excluded from free cash).
		if eq := job.Wallet().Equity(); math.Abs(eq-11000) > 1e-9 {
			t.Fatalf("spot AccountEquity() = %v, want 11000", eq)
		}
		if ava := job.Wallet().Available(); math.Abs(ava-4000) > 1e-9 {
			t.Fatalf("spot AvailableBalance() = %v, want 4000", ava)
		}
		// the held coin is a position, not a second cash balance: selling it is the only way it becomes cash
		if exp := ledger.Exposure(btc.ID).Long; math.Abs(exp-1) > 1e-9 || wallet.Get("BTC").Available != 0 || wallet.Get("USDT").Available != 4000 {
			t.Fatalf("exposure %v, BTC cash %v, USDT cash %v, want 1/0/4000", exp, wallet.Get("BTC").Available, wallet.Get("USDT").Available)
		}
	})

	// 3) SharedAccount execution ledger.
	t.Run("SharedAccountLedger", func(t *testing.T) {
		key := ledger.AccountKey{VenueSessionIdentity: "ts02-shared", Account: "default", SettlementDomain: "USDT"}
		registry := &exacct.AccountRegistry{}
		owner, err := registry.Acquire(key)
		if err != nil {
			t.Fatal(err)
		}
		adapter, err := testkit.NewPaperAdapter(dnum.NewFromInt(20000), dnum.Zero, dnum.Zero)
		if err != nil {
			t.Fatal(err)
		}
		service, err := exacct.NewSharedAccount(owner, exacct.SharedExecutionOptions{
			Memory:                true,
			Adapter:               adapter,
			AuthoritativeSnapshot: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		borrow := service.Borrow()
		t.Cleanup(func() {
			borrow.Release()
			_ = service.Close()
			registry.Close()
		})

		if err := borrow.BootstrapCapital(context.Background(), map[ledger.StrategyID]dnum.Dec{
			"s1": dnum.NewFromInt(20000),
		}, 1000); err != nil {
			t.Fatal(err)
		}

		coreState, coreErr := core.NewState(nil)
		if coreErr != nil {
			t.Fatal(coreErr)
		}
		defer coreState.Close()
		coreState.SetMode(core.ModeBacktest)

		deps := completeTraderDepsForTest(&biz.RuntimeDeps{
			Env: &rtenv.Env{Core: coreState},

			ExecBinding: biz.SharedExec(borrow, nil),
		})
		job := &strat.StratJob{Account: "default", Strat: &strat.TradeStrat{
			Spec: strat.Spec{
				Name: "shared",
			},
		}}
		engine.Of(job).BindRuntimeState(deps.Strategies, deps.Core, deps.Clock)

		if eq, ava, dd := job.Wallet().Equity(), job.Wallet().Available(), job.Wallet().Drawdown(); math.Abs(eq-20000) > 1e-9 || math.Abs(ava-20000) > 1e-9 || dd != 0 {
			t.Fatalf("account.SharedAccount initial metrics = (%v, %v, %v), want (20000, 20000, 0)", eq, ava, dd)
		}

		// Apply a fee/funding debit of -2000 to verify real-time equity & HWM drawdown on SharedAccount.
		if err := borrow.CashEvent(ledger.CashEvent{
			ID:           "funding-debit-1",
			Kind:         ledger.Funding,
			AccountDelta: dnum.NewFromInt(-2000),
			Postings:     []ledger.CashPosting{{Strategy: "s1", Amount: dnum.NewFromInt(-2000)}},
			AtMS:         2000,
		}); err != nil {
			t.Fatal(err)
		}
		if eq, dd := job.Wallet().Equity(), job.Wallet().Drawdown(); math.Abs(eq-18000) > 1e-9 || math.Abs(dd-0.10) > 1e-9 {
			t.Fatalf("account.SharedAccount post-debit metrics = (%v, %v), want (18000, 0.10)", eq, dd)
		}
	})
}
