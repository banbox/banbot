package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// A split that consumes every entry fill must leave nothing to mark or settle, including when Amount and Filled
// differ by a floating point remainder: the order manager hands back the order itself instead of a zero-fill
// remainder, and a remainder record without fills never touches the account.
func TestNoProfitFromUnfilledOrderRemainder(t *testing.T) {
	const initial = 1000.0
	ins := ledgerInsForTest(1, "SPLITDUST/USDT:USDT", orm.KindPerp)
	rig := newLedgerRigForTest(t, &config.Config{WalletAmounts: map[string]float64{"USDT": initial}}, ins)
	od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "dust", Amount: 10})
	filled := od.Enter.Filled
	if filled != 10 {
		t.Fatalf("entry filled %v, want 10", filled)
	}
	od.Enter.Amount = math.Nextafter(filled, math.Inf(1))
	if err := rig.bar(ins, "1h", rig.deps.Clock.TimeMS(), 3_600_000, 100, 100, 90, 90); err != nil {
		t.Fatal(err)
	}
	marked := rig.wallets.EquityWithOrders([]*ormo.InOutOrder{od})
	if math.Abs(marked-(initial-100)) > 1e-9 || math.Abs(od.Profit+100) > 1e-9 {
		t.Fatalf("marked equity = %v, order profit = %v, want %v and -100", marked, od.Profit, initial-100)
	}

	// the manager's split of (all but a rounding remainder of) the order is the order itself
	if part := rig.mgr.CutOrder(od, filled/od.Enter.Amount, 0); part != od {
		t.Fatalf("split of the whole fill returned %v, want the order itself", part)
	}
	// a raw record split leaves a parent without fills: closing it is a cancellation that moves no money
	part := od.CutPart(filled, 0)
	if od.Enter.Filled != 0 || part.Enter.Filled != filled {
		t.Fatalf("unexpected quantities in split: parent=%g part=%g", od.Enter.Filled, part.Enter.Filled)
	}
	if got := rig.wallets.EquityWithOrders([]*ormo.InOutOrder{od, part}); got != marked {
		t.Fatalf("split changed the marked equity: %v != %v", got, marked)
	}
	if err := rig.mgr.LocalExit(od, 0, "dust", 90, "", ""); err != nil {
		t.Fatal(err)
	}
	// (a record closed without any fill is dropped: InOutStatusDelete)
	if od.Status != ormo.InOutStatusDelete || od.Profit != 0 || od.Exit.Filled != 0 {
		t.Fatalf("zero-fill remainder settled something: status=%d profit=%v exit filled=%v", od.Status, od.Profit, od.Exit.Filled)
	}
	if got := rig.wallets.EquityWithOrders(nil); got != marked {
		t.Fatalf("zero-fill remainder changed the account: %v != %v", got, marked)
	}
	if pos := rig.wallets.Ledger().Exposure(ins.ID); pos.Long != filled {
		t.Fatalf("ledger position = %v, want the %v the part holds", pos.Long, filled)
	}

	// the part closes the whole position: the cash is the initial amount plus its profit
	rig.close(t, ins, 90, part)
	if pos := rig.wallets.Ledger().Exposure(ins.ID); pos.Long != 0 || pos.Short != 0 {
		t.Fatalf("position left after the part closed: %+v", pos)
	}
	if got := rig.cash("USDT"); math.Abs(part.Profit+100) > 1e-9 || math.Abs(got-(initial+part.Profit)) > 1e-9 {
		t.Fatalf("settled cash = %v, part profit = %v, want %v and -100", got, part.Profit, initial-100)
	}
}
