package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// Closing a spot entry that never filled is a cancellation: the account holds no base position to sell, so
// nothing is booked and the quote cash is all free again.
func TestExitOdSkipsZeroAvailableSpotBase(t *testing.T) {
	ins := ledgerInsForTest(900001, "ZEROEXIT/USDT", orm.KindSpot)
	rig := newLedgerRigForTest(t, &config.Config{WalletAmounts: map[string]float64{"USDT": 5}}, ins)
	rig.at(rig.deps.Clock.TimeMS(), ins, 1)
	od, err := rig.mgr.EnterOrder(ins, "1h", &strat.EnterReq{Tag: "never", StratName: "rig", Amount: 5, Limit: 1})
	if err != nil || od == nil {
		t.Fatalf("enter: od=%v err=%v", od, err)
	}
	rig.close(t, ins, 1, od)

	// a record closed without any fill is dropped: InOutStatusDelete
	if od.Status != ormo.InOutStatusDelete || od.Enter.Filled != 0 || od.Exit.Filled != 0 || od.Profit != 0 {
		t.Fatalf("cancelled entry: status=%d filled=%v/%v profit=%v", od.Status, od.Enter.Filled, od.Exit.Filled, od.Profit)
	}
	if pos := rig.wallets.Ledger().Exposure(ins.ID); pos != (account.Exposure{}) {
		t.Fatalf("cancelled entry left a position: %+v", pos)
	}
	balances := rig.wallets.Ledger().Balances()
	if _, ok := balances["ZEROEXIT"]; ok {
		t.Fatalf("cancelled entry created a base balance: %+v", balances["ZEROEXIT"])
	}
	if quote := balances["USDT"]; quote.Free != 5 || quote.Margin != 0 || quote.Unsettled != 0 {
		t.Fatalf("quote cash after the cancellation = %+v, want 5 free", quote)
	}
}

// A partial exit of a spot holding sells exactly its part: the rest stays in the ledger as a sellable position.
func TestExitOdPreservesPositiveSpotPartialExit(t *testing.T) {
	ins := ledgerInsForTest(900002, "PARTIALEXIT/USDT", orm.KindSpot)
	rig := newLedgerRigForTest(t, &config.Config{WalletAmounts: map[string]float64{"USDT": 100}}, ins)
	od := rig.Open(t, ins, 10, &strat.EnterReq{Tag: "hold", Amount: 2})
	if pos := rig.wallets.Ledger().Exposure(ins.ID); pos.Long != 2 || rig.cash("USDT") != 80 {
		t.Fatalf("after the buy: position=%v cash=%v, want 2 and 80", pos.Long, rig.cash("USDT"))
	}
	part := rig.mgr.CutOrder(od, 0.5, 0)
	if part == nil || part == od {
		t.Fatalf("half split returned %v", part)
	}
	rig.deps.Clock.AdvanceMS(60_000)
	rig.close(t, ins, 10, part)

	pos := rig.wallets.Ledger().Exposure(ins.ID)
	if pos.Long != 1 || pos.LongSellable != 1 {
		t.Fatalf("remaining base position = %v (sellable %v), want 1", pos.Long, pos.LongSellable)
	}
	if part.Exit.Filled != 1 || od.Enter.Filled != 1 || od.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("part exit filled=%v, parent filled=%v status=%d", part.Exit.Filled, od.Enter.Filled, od.Status)
	}
	if got := rig.cash("USDT"); got != 90 {
		t.Fatalf("quote cash = %v, want 90", got)
	}
}

// A spot round trip with fees on both legs: the exit sells the whole holding, no base balance or position is
// left, and the quote cash is the initial amount plus the order's profit after fees.
func TestConfirmOdExitUsesNetSpotBaseAfterEntryFee(t *testing.T) {
	ins := ledgerInsForTest(900003, "BASEFEE/USDT", orm.KindSpot)
	ins.Taker = 0.001
	rig := newLedgerRigForTest(t, &config.Config{WalletAmounts: map[string]float64{"USDT": 20_000}}, ins)
	od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "fee", Amount: 100})
	if math.Abs(od.Enter.FeeQuote-10) > 1e-9 || od.Enter.FeeType != "USDT" || od.Enter.Filled != 100 {
		t.Fatalf("entry fee=%v %s filled=%v, want 10 USDT on 100", od.Enter.FeeQuote, od.Enter.FeeType, od.Enter.Filled)
	}
	if got := rig.cash("USDT"); math.Abs(got-(20_000-10_000-10)) > 1e-9 {
		t.Fatalf("quote cash after the buy = %v, want 9990", got)
	}
	rig.deps.Clock.AdvanceMS(60_000)
	rig.close(t, ins, 110, od)

	if pos := rig.wallets.Ledger().Exposure(ins.ID); pos.Long != 0 || od.Exit.Filled != 100 {
		t.Fatalf("base position after exit = %v, exit filled %v; want 0 and 100", pos.Long, od.Exit.Filled)
	}
	balances := rig.wallets.Ledger().Balances()
	if base, ok := balances["BASEFEE"]; ok && base != (account.LedgerBalance{}) {
		t.Fatalf("base balance after exit = %+v, want none", base)
	}
	// 100 x (110 - 100) - 10 - 11
	if math.Abs(od.Profit-979) > 1e-9 || math.Abs(od.Exit.FeeQuote-11) > 1e-9 {
		t.Fatalf("profit=%v exit fee=%v, want 979 and 11", od.Profit, od.Exit.FeeQuote)
	}
	if got := balances["USDT"].Free; math.Abs(got-20_979) > 1e-9 {
		t.Fatalf("quote balance after exit = %.12f, want 20979", got)
	}
}
