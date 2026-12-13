package trader

import (
	"slices"
	"strconv"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	orderspkg "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type deterministicFillExchange struct {
	banexg.BanExchange
}

func (e *deterministicFillExchange) CalculateFee(string, string, string, float64, float64, bool,
	map[string]interface{}) (*banexg.Fee, *errs.Error) {
	return &banexg.Fee{}, nil
}

func (e *deterministicFillExchange) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketSpot}
}

func TestLegacyFillPendingOrdersUsesStableBusinessOrder(t *testing.T) {
	testFillPendingOrdersUsesStableBusinessOrder(t, true, false)
}

func TestDeterministicFillPendingOrdersUsesStableBusinessOrder(t *testing.T) {
	testFillPendingOrdersUsesStableBusinessOrder(t, false, true)
}

func TestFrozenReplayFillPendingOrdersPreservesSuppliedBusinessOrder(t *testing.T) {
	oldBackTest := testBackTest
	oldEnvReal := testEnvReal
	oldLiveMode := testLive
	oldData := testCfg
	oldPairs := testCfg.Pairs
	oldPairFilters := testCfg.PairFilters
	oldPairMgr := testCfg.PairMgr
	testBackTest = true
	testEnvReal = false
	testLive = false
	testCfg.BTLegacyWallet = true
	testCfg.BTStrict = true
	testCfg.BTNoKlineDownload = true
	testCfg.Pairs = []string{"DETERMINISTIC/USDT"}
	testCfg.PairFilters = nil
	testCfg.PairMgr = &config.PairMgrConfig{}
	t.Cleanup(func() {
		testBackTest = oldBackTest
		testEnvReal = oldEnvReal
		testLive = oldLiveMode
		testCfg = oldData
		testCfg.Pairs = oldPairs
		testCfg.PairFilters = oldPairFilters
		testCfg.PairMgr = oldPairMgr
	})

	exs := deterministicInstrument()
	evt := orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
		Time: 1_700_000_000_000, Open: 100, High: 100, Low: 100, Close: 100,
	}, nil, false, true)
	admit, _ := deterministicAdmission(t, map[int64]float64{1: 60, 2: 50, 3: 40})
	var callbackIDs []int64
	var admittedIDs []int64
	exchange, prices, clock, orderState := deterministicOrderRuntime()
	mgr := deterministicLocalMgr(t, exchange, prices, clock, orderState)
	mgr.CallBack = func(od *ormo.InOutOrder, _ bool) {
		callbackIDs = append(callbackIDs, od.ID)
		if admit(od.ID) {
			admittedIDs = append(admittedIDs, od.ID)
		}
	}
	orders := []*ormo.InOutOrder{
		deterministicPendingExit(orderState, 3, exs.Symbol),
		deterministicPendingExit(orderState, 2, exs.Symbol),
		deterministicPendingExit(orderState, 1, exs.Symbol),
	}
	deterministicSeedPositions(t, mgr, orders...)

	if _, err := mgr.FillPendingOrders(orders, evt); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(callbackIDs, []int64{3, 2, 1}) {
		t.Fatalf("callback order = %v, want supplied order [3 2 1]", callbackIDs)
	}
	if !slices.Equal(admittedIDs, []int64{3, 2}) {
		t.Fatalf("admitted orders = %v, want supplied-order result [3 2]", admittedIDs)
	}
}

func TestFrozenReplayMapRescanCanonicalizesOrder(t *testing.T) {
	oldMode, oldData := testBackTest, testCfg
	testBackTest = true
	testCfg.BTStrict = true
	testCfg.BTNoKlineDownload = true
	testCfg.Pairs = []string{"DETERMINISTIC/USDT"}
	testCfg.PairFilters = nil
	testCfg.PairMgr = &config.PairMgrConfig{}
	t.Cleanup(func() {
		testBackTest, testCfg = oldMode, oldData
	})

	for _, permutation := range [][]int64{{3, 1, 2}, {2, 3, 1}, {1, 2, 3}} {
		orders := make([]*ormo.InOutOrder, 0, len(permutation))
		for _, id := range permutation {
			orders = append(orders, &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id}})
		}
		(&orderspkg.SimBroker{EntryGate: orderspkg.EntryGate{RuntimeCore: processDepsForTest(t).Core}, Backtest: processDepsForTest(t).Core.IsBacktest()}).SortMapOrdersForBacktest(orders)
		if got := orderIDs(orders); !slices.Equal(got, []int64{1, 2, 3}) {
			t.Fatalf("permutation %v map rescan order = %v, want [1 2 3]", permutation, got)
		}
	}
}

func testFillPendingOrdersUsesStableBusinessOrder(t *testing.T, legacy, deterministic bool) {
	oldBackTest := testBackTest
	oldEnvReal := testEnvReal
	oldLiveMode := testLive
	oldData := testCfg
	testBackTest = true
	testEnvReal = false
	testLive = false
	testCfg.BTLegacyWallet = legacy
	testCfg.BTStrict = deterministic
	if legacy {
		testCfg.BTLegacyWallet = true
	}
	t.Cleanup(func() {
		testBackTest = oldBackTest
		testEnvReal = oldEnvReal
		testLive = oldLiveMode
		testCfg = oldData
	})

	exs := deterministicInstrument()
	evt := orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
		Time: 1_700_000_000_000, Open: 100, High: 100, Low: 100, Close: 100,
	}, nil, false, true)
	permutations := [][]int64{{1, 2, 3}, {3, 2, 1}, {2, 3, 1}}
	costs := map[int64]float64{1: 60, 2: 50, 3: 40}

	for _, permutation := range permutations {
		admit, available := deterministicAdmission(t, costs)
		var callbackIDs []int64
		var admittedIDs []int64
		exchange, prices, clock, orderState := deterministicOrderRuntime()
		mgr := deterministicLocalMgr(t, exchange, prices, clock, orderState)
		mgr.CallBack = func(od *ormo.InOutOrder, _ bool) {
			callbackIDs = append(callbackIDs, od.ID)
			if admit(od.ID) {
				admittedIDs = append(admittedIDs, od.ID)
			}
		}
		// The manager fills in the order its caller supplies; a runtime derives
		// that order from the open-order map, whatever its insertion order was.
		open := make(map[int64]*ormo.InOutOrder, len(permutation))
		for _, id := range permutation {
			open[id] = deterministicPendingExit(orderState, id, exs.Symbol)
		}
		orders := orderspkg.ExecutionOpenOrders(open, mgr.ExecutionDeps())
		deterministicSeedPositions(t, mgr, orders...)

		if _, err := mgr.FillPendingOrders(orders, evt); err != nil {
			t.Fatalf("permutation %v: fillPendingOrders() error: %v", permutation, err)
		}
		if !slices.Equal(callbackIDs, []int64{1, 2, 3}) {
			t.Errorf("permutation %v: callback order = %v, want [1 2 3]", permutation, callbackIDs)
		}
		if !slices.Equal(admittedIDs, []int64{1, 3}) {
			t.Errorf("permutation %v: admitted orders = %v, want [1 3]", permutation, admittedIDs)
		}
		if got := available(); got != 0 {
			t.Errorf("permutation %v: available = %v, want 0", permutation, got)
		}
	}
}

func TestDeterministicExitAndFillUsesStableBusinessOrder(t *testing.T) {
	oldMode := testBackTest
	oldEnvReal, oldLiveMode := testEnvReal, testLive
	oldData := testCfg
	testBackTest, testEnvReal, testLive = true, false, false
	testCfg.BTLegacyWallet, testCfg.BTStrict = false, true
	exchange, prices, clock, orderState := deterministicOrderRuntime()
	prices.SetBarPriceAt(clock.TimeMS(), deterministicInstrument(), 100)
	t.Cleanup(func() {
		testBackTest = oldMode
		testEnvReal, testLive = oldEnvReal, oldLiveMode
		testCfg = oldData
	})

	for _, permutation := range [][]int64{{11, 12, 13}, {13, 12, 11}, {12, 13, 11}} {
		var callbackIDs []int64
		mgr := deterministicLocalMgr(t, exchange, prices, clock, orderState)
		mgr.CallBack = func(order *ormo.InOutOrder, _ bool) {
			callbackIDs = append(callbackIDs, order.ID)
		}
		// As above: the supplied order is the runtime's open-order view.
		open := make(map[int64]*ormo.InOutOrder, len(permutation))
		for _, id := range permutation {
			order := deterministicPendingExit(orderState, id, "DETERMINISTIC/USDT")
			order.ExitTag, order.Exit = "", nil
			open[id] = order
		}
		orders := orderspkg.ExecutionOpenOrders(open, mgr.ExecutionDeps())
		deterministicSeedPositions(t, mgr, orders...)
		if err := mgr.ExitAndFill(orders, &strat.ExitReq{Tag: "deterministic", Force: true}); err != nil {
			t.Fatalf("permutation %v: %v", permutation, err)
		}
		if !slices.Equal(callbackIDs, []int64{11, 12, 13}) {
			t.Fatalf("permutation %v: callback order = %v", permutation, callbackIDs)
		}
	}
}

func TestCompareExitOpenOrdersIsTransitiveAtCentBoundary(t *testing.T) {
	orders := []*ormo.InOutOrder{
		{IOrder: &ormo.IOrder{ID: 1, InitPrice: 1}, Enter: &ormo.ExOrder{Amount: 0, Filled: 0}},
		{IOrder: &ormo.IOrder{ID: 2, InitPrice: 1}, Enter: &ormo.ExOrder{Amount: 0.004, Filled: 0}},
		{IOrder: &ormo.IOrder{ID: 3, InitPrice: 1}, Enter: &ormo.ExOrder{Amount: 0.008, Filled: 0}},
	}
	want := []int64{3, 1, 2}
	for _, permutation := range [][]*ormo.InOutOrder{
		{orders[0], orders[1], orders[2]},
		{orders[2], orders[1], orders[0]},
		{orders[1], orders[0], orders[2]},
	} {
		slices.SortFunc(permutation, func(a, b *ormo.InOutOrder) int {
			return orderspkg.CompareExitOpenOrders(a, b, false)
		})
		if got := orderIDs(permutation); !slices.Equal(got, want) {
			t.Fatalf("cent-boundary order = %v, want %v", got, want)
		}
	}
}

// deterministicOrderRuntime returns the exchange, prices and clock one test
// runtime owns, plus the order state that hands them to order methods.
func deterministicOrderRuntime() (*deterministicFillExchange, *marketstate.PriceState, *btime.ClockState, *ormo.OrderState) {
	exchange := &deterministicFillExchange{}
	prices := marketstate.NewPriceState()
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(btime.UTCStamp())
	orders := ormo.NewOrderState()
	orders.BindRuntime(clock, prices, exchange, nil)
	return exchange, prices, clock, orders
}

// deterministicInstrument is the instrument of the fixture orders, with the facts the account ledger needs.
func deterministicInstrument() *orm.Instrument {
	return ledgerInsForTest(155, "DETERMINISTIC/USDT", orm.KindSpot)
}

// deterministicAdmission is an account with 100 USDT on its own ledger. admit tries to open the cost of an
// order id (min_open_rate 0.9, so nothing is opened below the request) and books it when the ledger takes
// it: which orders get in depends on the order they arrive in. available is the cash left.
func deterministicAdmission(t testing.TB, costs map[int64]float64) (admit func(id int64) bool, available func() float64) {
	t.Helper()
	exs := deterministicInstrument()
	symbols := ormCatalog.NewCatalogForVenue("binance")
	if err := symbols.CacheChecked(exs); err != nil {
		t.Fatal(err)
	}
	wallets := account.NewVenueBalances("admission")
	biz.BindWalletOf(wallets, &biz.RuntimeDeps{
		Env: &rtenv.Env{Symbols: symbols, Config: config.NewSpec(&config.Config{BaseCurrency: "USDT"})},
	})
	wallets.SetWallets(map[string]float64{"USDT": 100})
	ledger := wallets.Ledger()
	li, err := ledger.Instrument(exs.ID)
	if err != nil {
		t.Fatal(err)
	}
	admit = func(id int64) bool {
		check, cErr := ledger.CheckEntry(li, true, costs[id]/100, 100, 1, 0.9, false, "")
		if cErr != nil {
			return false
		}
		if _, fErr := ledger.FillEntry(li, strconv.FormatInt(id, 10), true, check.Steps, 100, 1, false, 0); fErr != nil {
			t.Fatalf("book admitted order %d: %v", id, fErr)
		}
		return true
	}
	return admit, func() float64 { return ledger.Balances()["USDT"].Free }
}

// deterministicSeedPositions funds the manager's simulated account and books the filled entry of every order
// into its ledger, so that the exits have positions to close.
func deterministicSeedPositions(t testing.TB, mgr *orderspkg.SimBroker, orders ...*ormo.InOutOrder) {
	t.Helper()
	mgr.WalletsForOrder().SetWallets(map[string]float64{"USDT": 100_000})
	seedLedgerOrdersForTest(t, mgr, orders...)
}

// deterministicLocalMgr binds a local manager to the given runtime pieces and
// to a snapshot of the run mode and configuration the test set so far.
func deterministicLocalMgr(t testing.TB, exchange banexg.BanExchange, prices *marketstate.PriceState, clock *btime.ClockState, orders *ormo.OrderState) *orderspkg.SimBroker {
	t.Helper()
	deps := processDepsForTest(t)
	deps.Markets, deps.Clock, deps.Orders = marketsTyped(exchange, banexg.MarketLinear), clock, orders
	deps.Market = &marketstate.MarketState{Prices: prices}
	// the simulated account: a base currency and a catalog holding the fixture instrument
	cfg := testCfg
	cfg.BaseCurrency = "USDT"
	deps.Config = config.NewSpec(&cfg)
	deps.Symbols = ormCatalog.NewCatalogForVenue("binance")
	if err := deps.Symbols.CacheChecked(deterministicInstrument()); err != nil {
		t.Fatal(err)
	}
	mgr := &orderspkg.SimBroker{EntryGate: orderspkg.EntryGate{Account: config.DefAcc}}
	mgr.BindRuntimeDeps(deps)
	return mgr
}

func deterministicPendingExit(orders *ormo.OrderState, id int64, symbol string) *ormo.InOutOrder {
	order := deterministicPendingExitOrder(id, symbol)
	order.BindState(orders)
	return order
}

func deterministicPendingExitOrder(id int64, symbol string) *ormo.InOutOrder {
	return &ormo.InOutOrder{
		IOrder: &ormo.IOrder{
			ID: id, Sid: 155, Symbol: symbol, Timeframe: "1m", Status: ormo.InOutStatusFullEnter,
			ExitTag: "deterministic", InitPrice: 100, EnterAt: 1_699_999_940_000 + id, Leverage: 1,
		},
		Enter: &ormo.ExOrder{
			Enter: true, Side: banexg.OdSideBuy, Price: 100, Average: 100,
			Amount: 1, Filled: 1, Status: ormo.OdStatusClosed,
		},
		Exit: &ormo.ExOrder{
			Side: banexg.OdSideSell, OrderType: banexg.OdTypeMarket,
			CreateAt: 1_699_999_940_000, Amount: 1, Status: ormo.OdStatusInit,
		},
	}
}
