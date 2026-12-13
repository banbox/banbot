package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

// A contract position closed in two parts at different prices: the account's cash ends at the initial amount
// plus the profit of both records, with the entry fee shared between them and nothing left as margin.
func TestContractPartialExitPreservesWalletProfitIdentity(t *testing.T) {
	const initial = 1000.0
	ins := ledgerInsForTest(1, "PARTIALFEE/USDT:USDT", orm.KindPerp)
	ins.Taker = 0.002 // 2 on the 1000 entry notional
	rig := newLedgerRigForTest(t, &config.Config{Leverage: 10, WalletAmounts: map[string]float64{"USDT": initial}}, ins)
	od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "partial", Amount: 10})
	if od.Leverage != 10 || math.Abs(od.Enter.FeeQuote-2) > 1e-9 {
		t.Fatalf("entry leverage=%v fee=%v, want 10 and 2", od.Leverage, od.Enter.FeeQuote)
	}
	balance := rig.wallets.Ledger().Balances()["USDT"]
	if math.Abs(balance.Margin-100) > 1e-9 || math.Abs(balance.Free-(initial-2-100)) > 1e-9 {
		t.Fatalf("after entry margin=%v free=%v, want 100 and %v", balance.Margin, balance.Free, initial-102)
	}

	part := rig.mgr.CutOrder(od, 0.5, 0)
	if part == nil || part == od || part.Enter.Filled != 5 || od.Enter.Filled != 5 {
		t.Fatalf("half split: part=%v parent filled=%v", part, od.Enter.Filled)
	}
	if math.Abs(part.Enter.FeeQuote-1) > 1e-9 || math.Abs(od.Enter.FeeQuote-1) > 1e-9 {
		t.Fatalf("entry fee split = %v + %v, want 1 + 1", part.Enter.FeeQuote, od.Enter.FeeQuote)
	}
	rig.deps.Clock.AdvanceMS(60_000)
	rig.close(t, ins, 110, part)
	if pos := rig.wallets.Ledger().Exposure(ins.ID); pos.Long != 5 {
		t.Fatalf("position after the first part = %v, want 5", pos.Long)
	}
	rig.deps.Clock.AdvanceMS(60_000)
	rig.close(t, ins, 120, od)

	// part: 5 x 10 - 1 - 1.1 = 47.9; rest: 5 x 20 - 1 - 1.2 = 97.8
	if math.Abs(part.Profit-47.9) > 1e-9 || math.Abs(od.Profit-97.8) > 1e-9 {
		t.Fatalf("profits = %v and %v, want 47.9 and 97.8", part.Profit, od.Profit)
	}
	balance = rig.wallets.Ledger().Balances()["USDT"]
	wantBalance := initial + part.Profit + od.Profit
	if diff := balance.Free - wantBalance; math.Abs(diff) > 1e-9 || balance.Margin != 0 || balance.Unrealized != 0 {
		t.Fatalf("final balance identity differs by %.12f: free=%.12f margin=%v unrealized=%v initial=%.12f profit=%.12f",
			diff, balance.Free, balance.Margin, balance.Unrealized, initial, part.Profit+od.Profit)
	}
	if pos := rig.wallets.Ledger().Exposure(ins.ID); pos.Long != 0 || pos.Short != 0 {
		t.Fatalf("position left: %+v", pos)
	}
}
