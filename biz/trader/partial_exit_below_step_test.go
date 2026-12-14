package trader

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// A strategy's partial exit below half a quantity step cannot be traded. It is refused as below_lot and counted
// (v0.9.7 filled such a part as its own order row); the order stays open with its whole quantity. A part of at
// least one step is split off and exits.
func TestPartialExitBelowStepIsCountedAsBelowLot(t *testing.T) {
	ins := ledgerInsForTest(1, "SUBSTEP/USDT:USDT", orm.KindPerp)
	ins.Lot, ins.MinQty, ins.Rules.QtyStep = 0.001, 0.001, 0.001
	rig := newLedgerRigForTest(t, &config.Config{WalletAmounts: map[string]float64{"USDT": 10_000}}, ins)
	od := rig.Open(t, ins, 30_000, &strat.EnterReq{Tag: "long", Amount: 0.005})
	if od.Enter.Filled != 0.005 {
		t.Fatalf("entry filled %v, want 0.005", od.Enter.Filled)
	}

	// 5% of 0.005 = 0.00025: a quarter of a step
	part, err := rig.mgr.ExitOrder(od, &strat.ExitReq{Tag: "tp", Dirt: core.OdDirtLong, ExitRate: 0.05})
	if err != nil || part != nil {
		t.Fatalf("sub-step partial exit: part=%v err=%v, want nil and nil", part, err)
	}
	if od.Enter.Filled != 0.005 || od.ExitTag != "" || od.Exit != nil && od.Exit.Amount > 0 {
		t.Fatalf("order changed by a refused partial exit: filled=%v exitTag=%q", od.Enter.Filled, od.ExitTag)
	}
	code := rule.BelowLot.String()
	if got := rig.mgr.RejectCounts()[ins.Symbol+" "+code]; got != 1 {
		t.Fatalf("rejections %v, want one %s", rig.mgr.RejectCounts(), code)
	}
	// the order itself was not refused: it carries no reject mark
	if got := od.GetInfoString(ormo.OdInfoReject); got != "" {
		t.Fatalf("open order marked rejected: %q", got)
	}

	// 40% of 0.005 = 0.002: two steps are split off and exit
	part, err = rig.mgr.ExitOrder(od, &strat.ExitReq{Tag: "tp", Dirt: core.OdDirtLong, ExitRate: 0.4})
	if err != nil || part == nil || part == od {
		t.Fatalf("tradable partial exit: part=%v err=%v", part, err)
	}
	if diff := part.Enter.Filled - 0.002; diff > 1e-12 || diff < -1e-12 {
		t.Fatalf("part quantity %v, want 0.002", part.Enter.Filled)
	}
	if got := rig.mgr.RejectCounts()[ins.Symbol+" "+code]; got != 1 {
		t.Fatalf("a tradable part was counted as a rejection: %v", rig.mgr.RejectCounts())
	}
}
