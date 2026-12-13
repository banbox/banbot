package trader

import (
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	orderspkg "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// testCfg and testAccounts are the configuration and accounts a test prepares before it builds its explicit
// dependencies; explicitDepsForTest snapshots them. No production code reads them.
var (
	testCfg      config.Config
	testAccounts map[string]*config.AccountConfig
)

// marketsTyped is a one-market set over exchange whose venue market type is market (the adapter may report none).
// It is traded by accounts, the paper account when none is given.
func marketsTyped(exchange banexg.BanExchange, market string, accounts ...string) *exgmarket.Markets {
	if len(accounts) == 0 {
		accounts = []string{config.DefAcc}
	}
	set := &exgmarket.Markets{}
	set.AddMarket(&exgmarket.MarketCtx{Label: "binance_" + market, Type: market, Accounts: accounts}, exchange, exchange)
	return set
}

// marketsForTest is a one-market set of the given venue market type over an adapter that only names the venue:
// it has no market table, so every instrument lookup on it fails with the adapter's error.
func marketsForTest(market string) *exgmarket.Markets {
	return marketsTyped(exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "binance", MarketType: market}}), market)
}

// explicitDepsForTest builds the explicit runtime dependencies of one test.
// Run mode, environment and configuration are copied once from the process
// flags the test already set, so every later change must go through the
// returned state, clock, prices or a rebind.
func explicitDepsForTest(t testing.TB, market string) *biz.RuntimeDeps {
	t.Helper()
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	switch {
	case testBackTest:
		state.SetMode(core.ModeBacktest)
	case testLive:
		state.SetMode(core.ModeLive)
	}
	if testEnvReal {
		state.SetEnv(core.EnvProd)
	}
	clock := btime.NewClockState(testBackTest, nil)
	if testBackTest {
		clock.SetTimeMS(btime.UTCStamp())
	}
	cfg := testCfg
	return &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: clock, Config: config.NewSpec(&cfg), Markets: marketsForTest(market)},

		Market: marketstate.NewMarketState(),

		Accounts: rtenv.NewAccountBook(testAccounts),
	}
}

// bindWalletSymbolsForTest binds wallets to an explicit runtime of the symbols'
// exchange and market whose own catalog holds them.
func bindWalletSymbolsForTest(t testing.TB, wallets *account.VenueBalances, symbols ...*orm.Instrument) *biz.RuntimeDeps {
	t.Helper()
	deps := explicitDepsForTest(t, exgmarket.MarketTypeOf(symbols[0].Kind, symbols[0].Inverse))
	deps.Symbols = ormCatalog.NewCatalogForVenue(symbols[0].Scope)
	if err := deps.Symbols.SetInstruments(symbols); err != nil {
		t.Fatal(err)
	}
	biz.BindWalletOf(wallets, deps)
	return deps
}

// processDepsForTest snapshots the process flags and configuration the test
// set so far into explicit dependencies of a linear-contract runtime.
// Run flags of the runtime built by processDepsForTest. They are test-owned inputs, not process state of the
// code under test.
var testBackTest, testLive, testEnvReal bool

func processDepsForTest(t testing.TB) *biz.RuntimeDeps {
	t.Helper()
	deps := explicitDepsForTest(t, banexg.MarketLinear)
	return deps
}

// explicitTraderForTest returns a Trader over explicit dependencies of a spot
// runtime: run mode, configuration and accounts are snapshotted from what the
// test set so far, while strategy, order, trading and symbol state are new and
// owned by the returned dependencies (symbols are cached in the catalog).
func explicitTraderForTest(t testing.TB, symbols ...*orm.Instrument) (*Trader, *biz.RuntimeDeps) {
	t.Helper()
	deps := explicitDepsForTest(t, banexg.MarketSpot)
	deps.Strategies = engine.NewState()
	deps.Orders = ormo.NewOrderState()
	deps.Trading = biz.NewTradingState()
	deps.Symbols = ormCatalog.NewCatalog()
	for _, exs := range symbols {
		if err := deps.Symbols.CacheChecked(exs); err != nil {
			t.Fatal(err)
		}
	}
	return &Trader{runtime: deps}, deps
}

// bindWalletForTest binds wallets to explicit runtime dependencies for market.
func bindWalletForTest(t testing.TB, wallets *account.VenueBalances, market string) *biz.RuntimeDeps {
	t.Helper()
	deps := explicitDepsForTest(t, market)
	biz.BindWalletOf(wallets, deps)
	return deps
}

// setBarPriceForTest records a bar price at the current time of the bound clock.
func setBarPriceForTest(deps *biz.RuntimeDeps, symbol string, price float64) {
	ins, err := deps.Symbols.Resolve(symbol)
	if err != nil || ins == nil {
		panic("setBarPriceForTest: unknown symbol " + symbol)
	}
	deps.Market.Prices.SetBarPriceAt(deps.Clock.TimeMS(), ins, price)
}

// ledgerInsForTest is an instrument carrying the facts the account ledger needs (a venue sync stores them):
// units, price and quantity grid, minimum notional and a vouched zero fee. Tests set Maker/Taker for fees.
func ledgerInsForTest(id int32, symbol, kind string) *orm.Instrument {
	base, quote, settle, _ := core.SplitSymbol(symbol)
	if settle == "" {
		settle = quote
	}
	return &orm.Instrument{ID: id, Scope: "binance", Kind: kind, Symbol: symbol, Asset: banexg.AssetCrypto,
		Base: base, Quote: quote, Settle: settle, Multiplier: 1, Tick: 0.0001, Lot: 0.0001, MinQty: 0.0001,
		Fractional: true, MaxLeverage: 20, Rules: orm.InsRules{QtyStep: 0.0001, MinNotional: 1},
		Fees: orm.InsFees{RatesKnown: true}}
}

// ledgerRig is a back-test runtime with one simulated account ("default") whose money is an account ledger,
// driven through the real SimBroker.
type ledgerRig struct {
	deps    *biz.RuntimeDeps
	mgr     *orderspkg.SimBroker
	wallets *account.VenueBalances
}

// newLedgerRigForTest builds the runtime for the given instruments. cfg may be nil; unset markets, base
// currency (the first instrument's settlement currency), wallet (10000 of the base currency), leverage (1)
// and account are filled in.
func newLedgerRigForTest(t testing.TB, cfg *config.Config, instruments ...*orm.Instrument) *ledgerRig {
	t.Helper()
	if cfg == nil {
		cfg = &config.Config{}
	}
	first := instruments[0]
	market := banexg.MarketLinear
	if first.Kind == orm.KindSpot {
		market = banexg.MarketSpot
	} else if first.Inverse {
		market = banexg.MarketInverse
	}
	if len(cfg.Markets) == 0 {
		cfg.Markets = config.SingleMarket("crypto", "binance", market)
	}
	if cfg.BaseCurrency == "" {
		cfg.BaseCurrency = first.Settle
	}
	if cfg.WalletAmounts == nil {
		cfg.WalletAmounts = map[string]float64{cfg.BaseCurrency: 10_000}
	}
	if cfg.Leverage == 0 {
		cfg.Leverage = 1
	}
	if cfg.Accounts == nil {
		cfg.Accounts = map[string]*config.AccountConfig{"default": {Leverage: cfg.Leverage}}
	}
	if cfg.Name == "" {
		cfg.Name = "ledger-rig"
	}
	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coreState.Close)
	coreState.SetMode(core.ModeBacktest)
	coreState.SetMode(core.ModeBacktest)
	coreState.SetEnv(core.EnvDryRun)
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(1_704_067_200_000)
	symbols := ormCatalog.NewCatalogWithAllocatorForVenue(ormCatalog.NewSIDAllocator(), "binance")
	markets := make(map[string]*banexg.Market, len(instruments))
	for _, ins := range instruments {
		if cErr := symbols.CacheChecked(ins); cErr != nil {
			t.Fatal(cErr)
		}
		markets[ins.Symbol] = &banexg.Market{ID: ins.Symbol, Symbol: ins.Symbol, Base: ins.Base, Quote: ins.Quote, Settle: ins.Settle,
			Type: market, Spot: market == banexg.MarketSpot, Contract: market != banexg.MarketSpot, Swap: market != banexg.MarketSpot,
			Linear: market == banexg.MarketLinear, Inverse: market == banexg.MarketInverse, Active: true, ContractSize: 1}
	}
	exchange := exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "binance", MarketType: market},
		MarketStore: banexg.MarketStore{Markets: markets}})
	accounts := make(map[string]*config.AccountConfig, len(cfg.Accounts))
	for name, acc := range cfg.Accounts {
		copied := *acc
		accounts[name] = &copied
	}
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: coreState, Clock: clock, Config: config.NewSpecWithDirs(cfg, t.TempDir(), ""), Symbols: symbols, Markets: marketsTyped(exchange, market, "default")},

		Market: marketstate.NewMarketState(),
		Batch:  engine.NewBatchState(), Strategies: engine.NewState(), Orders: ormo.NewOrderState(),
		Trading:        biz.NewTradingState(),
		Accounts:       rtenv.NewAccountBook(accounts),
		DefaultAccount: "default",
	}
	if bErr := BindRuntimeDeps(deps); bErr != nil {
		t.Fatal(bErr)
	}
	deps.Orders.SetTask("default", &ormo.BotTask{ID: 1})
	wallets := biz.InitFakeWallets(deps)
	orderspkg.InitSimOrderMgr(deps, func(*ormo.InOutOrder, bool) {}, false)
	return &ledgerRig{deps: deps, mgr: deps.Trading.OrderManager("default").(*orderspkg.SimBroker), wallets: wallets}
}

// at moves the clock and records price as the instrument's last bar price.
func (r *ledgerRig) at(ms int64, ins *orm.Instrument, price float64) {
	r.deps.Clock.SetTimeMS(ms)
	r.deps.Market.Prices.SetBarPriceAt(ms, ins, price)
}

// open places an entry through the order manager and fills it at price at the current clock time.
func (r *ledgerRig) Open(t testing.TB, ins *orm.Instrument, price float64, req *strat.EnterReq) *ormo.InOutOrder {
	t.Helper()
	nowMS := r.deps.Clock.TimeMS()
	r.deps.Market.Prices.SetBarPriceAt(nowMS, ins, price)
	if req.StratName == "" {
		req.StratName = "rig"
	}
	od, err := r.mgr.EnterOrder(ins, "1h", req)
	if err != nil || od == nil {
		t.Fatalf("enter %s: od=%v err=%v", ins.Symbol, od, err)
	}
	if err = r.mgr.FillPendingEnter(od, price, nowMS); err != nil {
		t.Fatalf("fill entry of %s: %v", ins.Symbol, err)
	}
	return od
}

// close exits the orders at price at the current clock time.
func (r *ledgerRig) close(t testing.TB, ins *orm.Instrument, price float64, orders ...*ormo.InOutOrder) {
	t.Helper()
	r.deps.Market.Prices.SetBarPriceAt(r.deps.Clock.TimeMS(), ins, price)
	if err := r.mgr.ExitAndFill(orders, &strat.ExitReq{Tag: "rig_close", Dirt: core.OdDirtBoth, Force: true}); err != nil {
		t.Fatalf("exit %s: %v", ins.Symbol, err)
	}
}

// bar feeds a finished bar [ms, ms+tfMS) to the order manager with the account's open orders.
func (r *ledgerRig) bar(ins *orm.Instrument, tf string, ms, tfMS int64, o, h, l, c float64) *errs.Error {
	r.deps.Clock.SetTimeMS(ms + tfMS)
	r.deps.Market.Prices.SetBarPriceAt(ms+tfMS, ins, c)
	evt := orm.NewDataSeriesFromKline(ins, tf, &banexg.Kline{Time: ms, Open: o, High: h, Low: l, Close: c, Volume: 1000}, nil, true, true)
	evt.EndMS, evt.IsWarmUp = ms+tfMS, false
	openMap, lock := r.deps.Orders.GetOpenODs("default")
	lock.Lock()
	orders := make([]*ormo.InOutOrder, 0, len(openMap))
	for _, od := range openMap {
		orders = append(orders, od)
	}
	lock.Unlock()
	orderspkg.SortOrdersByID(orders)
	return r.mgr.UpdateByDataSeries(orders, evt)
}

// cash is the free cash of a currency in the account ledger.
func (r *ledgerRig) cash(currency string) float64 {
	return r.wallets.Ledger().Balances()[currency].Free
}

// insForTest returns the instrument of a symbol in the catalog, caching a ledger-ready one (a perpetual for
// "BASE/QUOTE:SETTLE", else spot; wantID when free) when the catalog has none.
func insForTest(t testing.TB, symbols *ormCatalog.Catalog, symbol string, wantID int32) *orm.Instrument {
	t.Helper()
	ins, _ := symbols.Resolve(symbol)
	if ins != nil {
		return ins
	}
	// a catalog bound to markets resolves only the instruments of its venues: the ones cached here are remembered
	key := insCacheKey{symbols, symbol}
	if cached, ok := insCache.Load(key); ok {
		return cached.(*orm.Instrument)
	}
	kind := orm.KindSpot
	if strings.Contains(symbol, ":") {
		kind = orm.KindPerp
	}
	id := wantID
	for id <= 0 || symbols.BySID(id) != nil {
		id++
	}
	ins = ledgerInsForTest(id, symbol, kind)
	ins.Tick = 1e-8 // scripted fill prices stand as given
	if err := symbols.CacheChecked(ins); err != nil {
		t.Fatal(err)
	}
	insCache.Store(key, ins)
	return ins
}

type insCacheKey struct {
	symbols *ormCatalog.Catalog
	symbol  string
}

var insCache sync.Map

// seedLedgerOrdersForTest gives hand-built orders of a simulated account what the order manager would have
// produced for them: an instrument with rule facts in the manager's catalog (created for a symbol the catalog
// does not hold: a perpetual for "BASE/QUOTE:SETTLE", else spot), the order's Sid, a funded account, and the
// filled entry booked in the account ledger so that the exit has a position to close.
func seedLedgerOrdersForTest(t testing.TB, mgr *orderspkg.SimBroker, orders ...*ormo.InOutOrder) {
	t.Helper()
	wallets := mgr.WalletsForOrder()
	ledger := wallets.Ledger()
	if ledger == nil {
		wallets.SetWallets(map[string]float64{"USDT": 1_000_000})
		if ledger = wallets.Ledger(); ledger == nil {
			t.Fatal("the manager's simulated account has no ledger (base_currency?)")
		}
	}
	for _, od := range orders {
		ins := insForTest(t, mgr.Symbols, od.Symbol, int32(od.Sid))
		od.Sid = int64(ins.ID)
		if od.Enter == nil || !(od.Enter.Filled > 0) {
			continue
		}
		li, err := ledger.Instrument(ins.ID)
		if err != nil {
			t.Fatal(err)
		}
		price := od.Enter.Average
		if !(price > 0) {
			price = od.Enter.Price
		}
		steps := int64(math.Round(od.Enter.Filled / li.Step))
		if _, err = ledger.FillEntry(li, od.Key()+"/in", !od.Short, steps, price, od.Leverage, false, od.EnterAt); err != nil {
			t.Fatal(err)
		}
		if od.Ledger() == nil {
			od.SetLedger(&ormo.OrderLedger{Currency: li.Settle, Multiplier: li.Rules.Multiplier(), Inverse: li.Rules.Inverse()})
		}
	}
}

// sidsOf lists the ids of instruments.
func sidsOf(items []*orm.Instrument) []int32 {
	sids := make([]int32, 0, len(items))
	for _, ins := range items {
		sids = append(sids, ins.ID)
	}
	return sids
}

// testDataDeps returns the data-side deps of a hand-built *RuntimeDeps, creating them from its Env when the fixture
// was not assembled by a Runtime.
func testDataDeps(d *biz.RuntimeDeps) *data.RuntimeDeps {
	if d.Data == nil {
		d.Data = data.NewRuntimeDeps(d.Env, d.Market, d.Strategies, d.Catalog, d.Dump, d.Callbacks)
	}
	return d.Data
}
