package trader

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz"
	orderspkg "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type cleanupTestExchange struct {
	banexg.BanExchange
}

func (*cleanupTestExchange) CalculateFee(string, string, string, float64, float64, bool, map[string]interface{}) (*banexg.Fee, *errs.Error) {
	return &banexg.Fee{}, nil
}

// setupLocalCleanupTest builds a local order manager for account "cleanup-test". A simulated account
// (envReal false) is funded with 1,000,000 USDT on its account ledger; hand-built filled orders get their
// instrument and ledger position from seedLedgerOrdersForTest.
func setupLocalCleanupTest(t testing.TB, backtest, envReal bool) *orderspkg.SimBroker {
	t.Helper()
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeBy(backtest, envReal))
	if envReal {
		state.SetEnv(core.EnvProd)
	}
	cfg := config.NewSpecWithDirs(&config.Config{Accounts: map[string]*config.AccountConfig{"cleanup-test": {}}, BTNetCost: 15,
		BaseCurrency: "USDT", WalletAmounts: map[string]float64{"USDT": 1_000_000}}, t.TempDir(), "")
	trader := newCompleteTraderForTest(t, &biz.RuntimeDeps{
		Env:            &rtenv.Env{Core: state, Clock: btime.NewClockState(backtest, nil), Config: cfg, Symbols: catalog.NewCatalog(), Markets: marketsTyped(&cleanupTestExchange{}, banexg.MarketLinear)},
		DefaultAccount: "cleanup-test"})
	mgr := &orderspkg.SimBroker{EntryGate: orderspkg.EntryGate{Account: "cleanup-test"}, CallBack: func(*ormo.InOutOrder, bool) {}, ZeroAmts: make(map[string]int)}
	mgr.BindRuntimeDeps(trader.RuntimeDependencies())
	if !envReal {
		mgr.WalletsForOrder().SetWallets(map[string]float64{"USDT": 1_000_000})
	}
	return mgr
}

func cleanupPendingExit(id int64, symbol string) *ormo.InOutOrder {
	return &ormo.InOutOrder{
		IOrder: &ormo.IOrder{
			ID:        id,
			Symbol:    symbol,
			Status:    ormo.InOutStatusFullEnter,
			Timeframe: "1m",
			Strategy:  "cleanup-test",
			InitPrice: 10,
			EnterAt:   1,
			ExitTag:   core.ExitTagBotStop,
		},
		Enter: &ormo.ExOrder{
			Enter:     true,
			OrderType: banexg.OdTypeMarket,
			Side:      banexg.OdSideBuy,
			Price:     10,
			Average:   10,
			Amount:    1,
			Filled:    1,
			Status:    ormo.OdStatusClosed,
		},
		Exit: &ormo.ExOrder{
			OrderType: banexg.OdTypeMarket,
			Side:      banexg.OdSideSell,
			CreateAt:  1_700_000_000_000,
			Amount:    1,
			Status:    ormo.OdStatusInit,
		},
	}
}

func TestBacktestCleanupUsesLastHistoricalPrice(t *testing.T) {
	mgr := setupLocalCleanupTest(t, true, false)
	const symbol = "HIFI-CLEANUP/USDT:USDT"
	const lastPrice = 0.42
	mgr.Clock.SetTimeMS(1_700_000_000_000)
	mgr.Prices.SetBarPriceAt(mgr.Clock.TimeMS(), insForTest(t, mgr.Symbols, symbol, 0), lastPrice)
	mgr.Clock.SetTimeMS(mgr.Clock.TimeMS() + marketstate.Day10MSecs + 1)
	od := cleanupPendingExit(1, symbol)
	od.BindState(mgr.OrderState())
	seedLedgerOrdersForTest(t, mgr, od)

	affected, err := mgr.FillPendingOrders([]*ormo.InOutOrder{od}, nil)
	if err != nil {
		t.Fatalf("fill cleanup order: %v", err)
	}
	if affected != 1 || od.Status != ormo.InOutStatusFullExit || od.Exit.Average != lastPrice {
		t.Fatalf("stale historical price not used: affected=%d status=%d price=%v", affected, od.Status, od.Exit.Average)
	}
	// bought 1 at 10, sold at the last historical price: the ledger settled exactly that
	if left := mgr.WalletsForOrder().Ledger().OpenPositions(); len(left) != 0 || math.Abs(od.Profit-(lastPrice-10)) > 1e-9 {
		t.Fatalf("positions left %v, profit %v, want none and %v", left, od.Profit, lastPrice-10)
	}
}

func TestBacktestExitAndFillUsesLastHistoricalPrice(t *testing.T) {
	mgr := setupLocalCleanupTest(t, true, false)
	const symbol = "HIFI-ROTATION/USDT:USDT"
	const lastPrice = 0.42
	mgr.Clock.SetTimeMS(1_700_000_000_000)
	mgr.Prices.SetBarPriceAt(mgr.Clock.TimeMS(), insForTest(t, mgr.Symbols, symbol, 0), lastPrice)
	mgr.Clock.SetTimeMS(mgr.Clock.TimeMS() + marketstate.Day10MSecs + 1)
	od := cleanupPendingExit(1, symbol)
	od.ExitTag = ""
	od.Exit = nil
	od.BindState(mgr.OrderState())
	seedLedgerOrdersForTest(t, mgr, od)

	if err := mgr.ExitAndFill([]*ormo.InOutOrder{od}, &strat.ExitReq{Tag: core.ExitTagPairDel}); err != nil {
		t.Fatalf("fill rotation order: %v", err)
	}
	if od.Status != ormo.InOutStatusFullExit || od.Exit.Average != lastPrice {
		t.Fatalf("stale historical price not used: status=%d price=%v", od.Status, od.Exit.Average)
	}
}

func TestBacktestBaselineCleanupUsesExplicitCutoff(t *testing.T) {
	mgr := setupLocalCleanupTest(t, true, false)
	const cutoff = int64(1_700_000_000_000)
	const symbol = "BASELINE-CLEANUP/USDT:USDT"
	err := mgr.Symbols.SetInstruments([]*orm.Instrument{ledgerInsForTest(1, symbol, orm.KindPerp)})
	if err != nil {
		t.Fatalf("install test symbol: %v", err)
	}
	mgr.Clock.SetTimeMS(cutoff + marketstate.Day10MSecs)
	mgr.Prices.SetBarPriceAt(mgr.Clock.TimeMS(), insForTest(t, mgr.Symbols, symbol, 0), 12)
	od := cleanupPendingExit(1, symbol)
	od.Sid = 1
	od.ExitTag = ""
	od.Exit = nil
	orders := mgr.OrderState()
	orders.SetTask(mgr.Account, &ormo.BotTask{ID: 1})
	od.TaskID = 1
	od.BindState(orders)
	if err := od.Save(context.Background()); err != nil {
		t.Fatalf("save baseline order: %v", err)
	}
	seedLedgerOrdersForTest(t, mgr, od)
	if err := mgr.CleanUpAt(cutoff); err != nil {
		t.Fatalf("close baseline orders: %v", err)
	}
	if od.Status != ormo.InOutStatusFullExit || od.ExitTag != core.ExitTagBotStop ||
		od.ExitAt != cutoff+15_000 {
		t.Fatalf("baseline cleanup order=%+v, want bot_stop at %d", od, cutoff+15_000)
	}
	if mgr.Clock.TimeMS() != cutoff+marketstate.Day10MSecs {
		t.Fatalf("cleanup changed simulated clock: %d", mgr.Clock.TimeMS())
	}
}

func TestCleanupMissingPriceDoesNotSkipFollowingOrder(t *testing.T) {
	mgr := setupLocalCleanupTest(t, true, false)
	missing := cleanupPendingExit(1, "NO-CLEANUP-PRICE/USDT:USDT")
	following := cleanupPendingExit(2, "CLEANUP-PRICED/USDT:USDT")
	mgr.Prices.SetBarPriceAt(mgr.Clock.TimeMS(), insForTest(t, mgr.Symbols, following.Symbol, 0), 11)
	for _, od := range []*ormo.InOutOrder{missing, following} {
		od.BindState(mgr.OrderState())
	}
	seedLedgerOrdersForTest(t, mgr, missing, following)

	affected, err := mgr.FillPendingOrders([]*ormo.InOutOrder{missing, following}, nil)
	if err != nil {
		t.Fatalf("fill cleanup batch: %v", err)
	}
	if affected != 1 || following.Status != ormo.InOutStatusFullExit {
		t.Fatalf("following order skipped: affected=%d status=%d", affected, following.Status)
	}
	if missing.Status == ormo.InOutStatusFullExit {
		t.Fatal("order without a cached price was unexpectedly filled")
	}
	// only the priced position left the ledger
	if left := mgr.WalletsForOrder().Ledger().OpenPositions(); len(left) != 1 || left[0] != missing.Symbol {
		t.Fatalf("ledger positions after the batch = %v, want only %s", left, missing.Symbol)
	}
}

func TestNonBacktestCleanupStillRejectsStalePrice(t *testing.T) {
	mgr := setupLocalCleanupTest(t, true, false)
	const symbol = "LIVE-CLEANUP/USDT:USDT"
	mgr.Clock.SetTimeMS(1_700_000_000_000)
	mgr.Prices.SetBarPriceAt(mgr.Clock.TimeMS(), insForTest(t, mgr.Symbols, symbol, 0), 12)
	mgr.Clock.SetTimeMS(mgr.Clock.TimeMS() + marketstate.Day10MSecs + 1)
	mgr.RuntimeCore.SetMode(core.ModeLive)
	od := cleanupPendingExit(1, symbol)

	affected, err := mgr.FillPendingOrders([]*ormo.InOutOrder{od}, nil)
	if err != nil {
		t.Fatalf("fill non-backtest cleanup order: %v", err)
	}
	if affected != 0 || od.Status == ormo.InOutStatusFullExit {
		t.Fatalf("non-backtest accepted stale price: affected=%d status=%d", affected, od.Status)
	}
}

func TestCleanupFailsWithOpenOrders(t *testing.T) {
	mgr := setupLocalCleanupTest(t, true, false)
	openOds, lock := mgr.OrderState().GetOpenODs(mgr.Account)
	lock.Lock()
	openOds[1] = cleanupPendingExit(1, "NO-CLEANUP-PRICE-LEFT/USDT:USDT")
	openOds[1].BindState(mgr.OrderState())
	lock.Unlock()

	err := mgr.CleanUp()
	if err == nil || !strings.Contains(err.Error(), "open orders") {
		t.Fatalf("cleanup error = %v, want open-order residue", err)
	}
}

// A position the ledger holds without an order to close it is a residue the final close must report: the
// account would otherwise end with money committed to nothing.
func TestCleanupFailsWithLedgerPositionWithoutOrder(t *testing.T) {
	mgr := setupLocalCleanupTest(t, true, false)
	const symbol = "STALE-POSITION/USDT:USDT"
	stale := cleanupPendingExit(1, symbol)
	seedLedgerOrdersForTest(t, mgr, stale) // booked in the ledger, never registered as an open order
	mgr.Prices.SetBarPriceAt(mgr.Clock.TimeMS(), insForTest(t, mgr.Symbols, symbol, 0), 10)

	err := mgr.CleanUp()
	if err == nil || !strings.Contains(err.Error(), "ledger positions without orders") || !strings.Contains(err.Error(), symbol) {
		t.Fatalf("cleanup error = %v, want the ledger position residue of %s", err, symbol)
	}
	ledger := mgr.WalletsForOrder().Ledger()
	if left := ledger.OpenPositions(); len(left) != 1 || left[0] != symbol {
		t.Fatalf("ledger positions = %v, want the stale one kept", left)
	}
	if balance := ledger.Balances()["USDT"]; balance.Margin != 10 {
		t.Fatalf("margin committed to the stale position = %v, want 10", balance.Margin)
	}
}

func TestRuntimeCleanupFiltersOnlyOwnedHistory(t *testing.T) {
	manager := setupLocalCleanupTest(t, true, false)
	first, second := ormo.NewOrderState(), ormo.NewOrderState()
	unfilled := cleanupPendingExit(1001, "USDT")
	unfilled.Enter.Filled = 0
	filled := cleanupPendingExit(1002, "USDT")
	first.AddHistoricalOrder(unfilled)
	first.AddHistoricalOrder(filled)
	secondUnfilled := cleanupPendingExit(1003, "USDT")
	secondUnfilled.Enter.Filled = 0
	second.AddHistoricalOrder(secondUnfilled)
	manager.BindRuntimeDeps(&biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Config: config.NewSpec(&config.Config{})},

		Orders:         first,
		Trading:        biz.NewTradingState(),
		DefaultAccount: manager.Account,
	})
	if err := manager.CleanUp(); err != nil {
		t.Fatal(err)
	}
	if history := first.HistoricalOrders(); len(history) != 1 || history[0] != filled {
		t.Fatalf("unexpected cleaned history: %v", history)
	}
	if history := second.HistoricalOrders(); len(history) != 1 || history[0] != secondUnfilled {
		t.Fatal("cleanup changed sibling runtime history")
	}

	if !first.AddHistoricalOrder(unfilled) {
		t.Fatal("removed history ID remains reserved")
	}
}
