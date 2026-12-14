package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// liquidationRig opens 5 units at 100 with 10x leverage on a 100 USDT account (margin 50) and feeds one bar
// closing at closePrice.
func liquidationRig(t *testing.T, chargeOnBomb bool, closePrice float64) (*ledgerRig, *orm.Instrument, *ormo.InOutOrder, *errs.Error) {
	t.Helper()
	ins := ledgerInsForTest(1, "LIQUIDATION/USDT:USDT", orm.KindPerp)
	rig := newLedgerRigForTest(t, &config.Config{Leverage: 10, ChargeOnBomb: chargeOnBomb,
		WalletAmounts: map[string]float64{"USDT": 100}}, ins)
	rig.deps.Core.SetCheckWallets(true)
	od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "liq", Amount: 5})
	err := rig.bar(ins, "1h", rig.deps.Clock.TimeMS(), 3_600_000, 100, 100, closePrice, closePrice)
	return rig, ins, od, err
}

// Liquidation is the ledger's decision: the account's equity no longer covers the maintenance margin the rule
// set requires for its margined positions. The order manager reports it on the bar that causes it and changes
// nothing: positions and cash stay in the ledger until the runner closes or refills the account
// (charge_on_bomb: SetWallets), whatever the configuration says.
func TestLiquidationWalletResetPolicy(t *testing.T) {
	for _, chargeOnBomb := range []bool{false, true} {
		// a loss the margin still covers: 5 x 10 = 50 of 100
		rig, ins, od, err := liquidationRig(t, chargeOnBomb, 90)
		if err != nil {
			t.Fatalf("charge=%v: bar above the maintenance margin: %v", chargeOnBomb, err)
		}
		due, value, valued := rig.wallets.Ledger().LiquidationDue()
		li := rig.wallets.Ledger().Lookup(ins.ID)
		wantMaint := li.Rules.MaintMargin(rule.Buy, 90, 5)
		if due || !valued || !(wantMaint > 0) || math.Abs(value.MaintMargin.InexactFloat64()-wantMaint) > 1e-9 ||
			math.Abs(value.Equity.InexactFloat64()-50) > 1e-9 {
			t.Fatalf("charge=%v: due=%v valued=%v equity=%s maint=%s, want equity 50 above the rule's maintenance margin %v",
				chargeOnBomb, due, valued, value.Equity, value.MaintMargin, wantMaint)
		}
		if math.Abs(od.Profit+50) > 1e-9 {
			t.Fatalf("charge=%v: open order profit = %v, want -50", chargeOnBomb, od.Profit)
		}

		// the whole account is lost: 5 x 20 = 100
		rig, ins, od, err = liquidationRig(t, chargeOnBomb, 80)
		if err == nil || err.Code != core.ErrLiquidation {
			t.Fatalf("charge=%v: bar error = %v, want liquidation", chargeOnBomb, err)
		}
		if due, valued := rig.wallets.LiquidationDue(); !due || !valued {
			t.Fatalf("charge=%v: wallet liquidation due=%v valued=%v", chargeOnBomb, due, valued)
		}
		// nothing was settled or reset by the detection
		balance := rig.wallets.Ledger().Balances()["USDT"]
		if pos := rig.wallets.Ledger().Exposure(ins.ID); pos.Long != 5 || od.Status != ormo.InOutStatusFullEnter {
			t.Fatalf("charge=%v: position=%v order status=%d, want the open position kept", chargeOnBomb, pos.Long, od.Status)
		}
		if math.Abs(balance.Free+balance.Margin-100) > 1e-9 || math.Abs(balance.Unrealized+100) > 1e-9 {
			t.Fatalf("charge=%v: settlement state lost: %+v", chargeOnBomb, balance)
		}
		if got := rig.wallets.EquityWithOrders(nil); math.Abs(got) > 1e-9 {
			t.Fatalf("charge=%v: equity = %v, want 0", chargeOnBomb, got)
		}
		// the runner's refill empties the account, positions included
		rig.wallets.SetWallets(map[string]float64{"USDT": 100})
		if pos := rig.wallets.Ledger().Exposure(ins.ID); pos.Long != 0 || rig.cash("USDT") != 100 {
			t.Fatalf("charge=%v: refilled account position=%v cash=%v", chargeOnBomb, pos.Long, rig.cash("USDT"))
		}
		if due, valued := rig.wallets.LiquidationDue(); due || !valued {
			t.Fatalf("charge=%v: refilled account liquidation due=%v valued=%v", chargeOnBomb, due, valued)
		}
	}
}

// An account that cannot be valued is not liquidated: a missing mark is not a decision.
func TestLiquidationNeedsAvailableValue(t *testing.T) {
	ins := ledgerInsForTest(1, "NOMARK/USDT:USDT", orm.KindPerp)
	rig := newLedgerRigForTest(t, &config.Config{Leverage: 10, WalletAmounts: map[string]float64{"USDT": 100}}, ins)
	ledger := rig.wallets.Ledger()
	li, err := ledger.Instrument(ins.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ledger.FillEntry(li, "seed", true, int64(math.Round(5/li.Step)), 100, 10, false, rig.deps.Clock.TimeMS()); err != nil {
		t.Fatal(err)
	}
	if due, _, valued := ledger.LiquidationDue(); due || valued {
		t.Fatalf("without a mark: due=%v valued=%v, want no decision", due, valued)
	}
	if lErr := rig.mgr.CheckLiquidation(); lErr != nil {
		t.Fatalf("an account without a value was liquidated: %v", lErr)
	}
	rig.at(rig.deps.Clock.TimeMS(), ins, 80)
	ledger.Ver++
	if lErr := rig.mgr.CheckLiquidation(); lErr == nil || lErr.Code != core.ErrLiquidation {
		t.Fatalf("with the mark at 80: %v, want liquidation", lErr)
	}
}

// After a liquidation was reported, the final close settles the position once: the cash is the initial amount
// plus the order's profit and nothing stays committed.
func TestBacktestLiquidationCleanupSettlesContractOnce(t *testing.T) {
	const initial = 100.0
	rig, ins, od, liquidationErr := liquidationRig(t, false, 80)
	if liquidationErr == nil || liquidationErr.Code != core.ErrLiquidation {
		t.Fatalf("bar error = %v, want liquidation", liquidationErr)
	}
	if err := rig.mgr.CleanUp(); err != nil {
		t.Fatalf("cleanup liquidated order: %v", err)
	}
	if od.Status != ormo.InOutStatusFullExit || math.Abs(od.Profit+100) > 1e-9 {
		t.Fatalf("liquidated order status=%d profit=%v, want closed at -100", od.Status, od.Profit)
	}
	balance := rig.wallets.Ledger().Balances()["USDT"]
	wantBalance := initial + od.Profit
	if math.Abs(balance.Free-wantBalance) > 1e-9 || balance.Margin != 0 || balance.Unrealized != 0 {
		t.Fatalf("final balance = %+v, want initial + profit = %.12f free", balance, wantBalance)
	}
	if pos := rig.wallets.Ledger().Exposure(ins.ID); pos.Long != 0 {
		t.Fatalf("position left after cleanup: %+v", pos)
	}
	// a second cleanup has nothing left to settle
	if err := rig.mgr.CleanUp(); err != nil {
		t.Fatal(err)
	}
	if got := rig.cash("USDT"); math.Abs(got-wantBalance) > 1e-9 {
		t.Fatalf("balance after a second cleanup = %v, want %v", got, wantBalance)
	}
}

// EquityWithOrders reads the open orders, not the wallet's cached UnrealizedPOL: after same-bar exits the cache still
// holds the unrealized loss of orders whose realized loss is already in the balance (issue 162).
func TestEquityWithOrdersIgnoresStaleUnrealizedCache(t *testing.T) {
	wallet := &account.ItemWallet{
		Coin: "USDT", Available: 1698.6,
		Pendings: map[string]float64{}, Frozens: map[string]float64{},
		UnrealizedPOL: -2022.68, // stale: the orders it described are closed
	}
	wallets := &account.VenueBalances{Items: map[string]*account.ItemWallet{"USDT": wallet}}
	bindContractMarketForTest(t, wallets, true)
	if got := wallets.TotalLegal(nil, true); got > 0 {
		t.Fatalf("fixture: cached equity should be negative, got %v", got)
	}
	if got := wallets.EquityWithOrders(nil); math.Abs(got-1698.6) > 1e-9 {
		t.Fatalf("equity without open orders = %v, want the balance 1698.6", got)
	}
	open := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 2, Profit: -200, Status: ormo.InOutStatusFullEnter}}
	closed := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Profit: -999, Status: ormo.InOutStatusFullExit}}
	wallet.Frozens["open"] = 100
	if got := wallets.EquityWithOrders([]*ormo.InOutOrder{open, closed, nil}); math.Abs(got-(1698.6+100-200)) > 1e-9 {
		t.Fatalf("equity with one open order = %v", got)
	}
	// realized losses beyond the balance: equity <= 0 although UpdateOds never saw an unrealized loss
	wallet.Available, wallet.Frozens["open"] = -17.2, 0
	if got := wallets.EquityWithOrders(nil); got > 0 {
		t.Fatalf("depleted account equity = %v", got)
	}
}

func bindContractMarketForTest(t *testing.T, wallets *account.VenueBalances, contract bool) *biz.RuntimeDeps {
	t.Helper()
	market := banexg.MarketSpot
	if contract {
		market = banexg.MarketLinear
	}
	return bindWalletForTest(t, wallets, market)
}

// Spot: the base coin held in the wallet is already valued at the market price by TotalLegal, so the open order's
// profit must not be added again. A full-size long that loses half of its value is a -50% account, not a bankruptcy.
func TestEquityWithOrdersSpotDoesNotDoubleCountHolding(t *testing.T) {
	oldBT := testBackTest
	t.Cleanup(func() { testBackTest = oldBT })
	testBackTest = true
	wallets := &account.VenueBalances{Items: map[string]*account.ItemWallet{
		"USDT":   {Coin: "USDT", Pendings: map[string]float64{}, Frozens: map[string]float64{}},
		"SPOTEQ": {Coin: "SPOTEQ", Available: 2, Pendings: map[string]float64{}, Frozens: map[string]float64{}},
	}}
	oldCfg := testCfg
	t.Cleanup(func() { testCfg = oldCfg })
	testCfg.BaseCurrency = "USDT"
	// the base coin is converted by the instrument quoting it in the base currency
	deps := bindWalletSymbolsForTest(t, wallets, ledgerInsForTest(1, "SPOTEQ/USDT", orm.KindSpot))
	setBarPriceForTest(deps, "SPOTEQ/USDT", 50) // bought 2 SPOTEQ at 100 with the whole 200, the price fell to 50
	open := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Profit: -100, Status: ormo.InOutStatusFullEnter}}
	got := wallets.EquityWithOrders([]*ormo.InOutOrder{open})
	if math.Abs(got-100) > 1e-9 {
		t.Fatalf("spot equity = %v, want 100 (2 coins at 50, order profit already inside)", got)
	}
}

// Contract: only margin is frozen, the loss lives in the order profit; losing the whole margin (and more) is
// equity <= 0.
func TestEquityWithOrdersContractLossToZeroIsDepleted(t *testing.T) {
	wallet := &account.ItemWallet{Coin: "USDT", Available: 0, Pendings: map[string]float64{}, Frozens: map[string]float64{"open": 200}}
	wallets := &account.VenueBalances{Items: map[string]*account.ItemWallet{"USDT": wallet}}
	bindContractMarketForTest(t, wallets, true)
	open := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Profit: -50, Status: ormo.InOutStatusFullEnter}}
	if got := wallets.EquityWithOrders([]*ormo.InOutOrder{open}); math.Abs(got-150) > 1e-9 {
		t.Fatalf("contract equity = %v, want 150", got)
	}
	open.Profit = -200
	if got := wallets.EquityWithOrders([]*ormo.InOutOrder{open}); got > 0 {
		t.Fatalf("contract equity after losing the whole margin = %v, want <= 0", got)
	}
}
