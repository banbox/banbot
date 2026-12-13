package opt

import (
	"testing"

	"github.com/banbox/banbot/strat/engine"

	ords "github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/derive"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
)

func TestBacktestDerivedHandlerProcessesEntry(t *testing.T) {
	const tf, tag = "1m", "derived-entry"
	const start = 1_700_000_040_000
	const closeMS = start + 60_000
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeBacktest)
	state.SetBotRunning(true)
	symbols := ormCatalog.NewCatalogForVenue("test")
	a := &orm.Instrument{ID: 1, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	b := &orm.Instrument{ID: 2, Scope: "test", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"}
	if err := symbols.SetInstruments([]*orm.Instrument{a, b}); err != nil {
		t.Fatal(err)
	}
	lite := newBackTestLiteForTest(t, &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Symbols: symbols, Config: config.NewSpec(&config.Config{
			Accounts:      map[string]*config.AccountConfig{"default": {}},
			WalletAmounts: map[string]float64{"USDT": 1_000},
			BaseCurrency:  "USDT",
		})},
	}, ModeTrial, nil, nil, nil)
	if lite.runErr != nil {
		t.Fatal(lite.runErr)
	}
	t.Cleanup(lite.dp.Terminate)
	deps := lite.RuntimeDependencies()
	deps.Orders.SetTask(deps.DefaultAccount, &ormo.BotTask{ID: 1})
	for _, symbol := range []*orm.Instrument{a, b} {
		env, err := ta.NewBarEnv(symbol.Scope, testMarketLabel(deps.Symbols, symbol), symbol.Symbol, tf)
		if err != nil {
			t.Fatal(err)
		}
		deps.Strategies.SetEnv(strat.Key(symbol, tf), env)
	}
	envKey := strat.Key(a, tf)
	env, _ := deps.Strategies.Env(envKey)
	sub := strat.NewDeriveSub(&derive.Spec{TimeFrame: tf,
		Outputs: []derive.Output{{Name: "value", Expr: "BTC-ETH"}}})
	var orderID int64
	var callbacks int
	strategy := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: tag,
		},
		Handlers: strat.Handlers{
			OnDataSubs: func(*strat.StratJob) []*series.DataSub { return []*series.DataSub{sub} },
			OnData: strat.RouteData(strat.DataHandlers{
				Derived: func(job *strat.StratJob, event *strat.DataEvent) {
					callbacks++
					if event.DoneMS != closeMS || event.Float64("value") != 25 || lite.TimeMS() != closeMS {
						t.Fatalf("derived event at %d with value %v, backtest clock %d",
							event.DoneMS, event.Float64("value"), lite.TimeMS())
					}
					if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: tag, Amount: 1, OrderType: core.OrderTypeMarket}); err != nil {
						t.Fatal(err)
					}
					entered, exited, err := ords.ProcessJobOrders(job)
					if err != nil || len(entered) != 1 || len(exited) != 0 {
						t.Fatalf("processing derived entry returned %d entries, %d exits, %v", len(entered), len(exited), err)
					}
					orderID = entered[0].ID
				},
			}),
		},
	}
	job := &strat.StratJob{Account: deps.DefaultAccount, TimeFrame: tf, Ins: a, Strat: strategy,
		Env: env, DataHub: strat.NewDataHub()}
	engine.Of(job).BindRuntimeState(deps.Strategies, deps.Core, deps.Clock)
	subs := strat.CollectDataSubsWithSymbolState(symbols, job)
	job.DataHub.Configure(subs)
	if err := deps.Strategies.ConfigureDerivedJob(job.Account, job, subs); err != nil {
		t.Fatal(err)
	}
	deps.Strategies.SetJobMap(job.Account, envKey, map[string]*strat.StratJob{tag: job})
	feed := func(symbol *orm.Instrument, price float64) {
		t.Helper()
		bar := &banexg.Kline{Time: start, Open: price, High: price, Low: price, Close: price, Volume: 10}
		if !lite.FeedDataSeries(orm.NewDataSeriesFromKline(symbol, tf, bar, nil, false, true)) {
			t.Fatalf("backtest stopped while feeding %s, error %v, liquidation %+v", symbol.Symbol, lite.runErr, lite.liquidation)
		}
	}
	feed(a, 100)
	if callbacks != 0 {
		t.Fatal("derived handler ran before both legs arrived")
	}
	feed(b, 75)
	open, lock := deps.Orders.GetOpenODs(job.Account)
	lock.Lock()
	order := open[orderID]
	openCount := len(open)
	lock.Unlock()
	if callbacks != 1 || openCount != 1 || orderID == 0 || order == nil || order.EnterTag != tag ||
		order.Symbol != a.Symbol || order.EnterAt != closeMS || order.Enter.Amount != 1 {
		t.Fatalf("callbacks = %d, open orders = %d, order = %+v", callbacks, openCount, order)
	}
	if entries, exits := strat.GetJobInOutNum(job); entries != 0 || exits != 0 {
		t.Fatalf("pending order requests = %d entries and %d exits", entries, exits)
	}
}

// testMarketLabel is the label of the market listing an instrument ("" outside every market): the market a bar
// environment names.
func testMarketLabel(catalog *ormCatalog.Catalog, ins *orm.Instrument) string {
	if market := catalog.MarketOf(ins); market != nil {
		return market.Label
	}
	return ""
}
