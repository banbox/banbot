package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

func marginRig(t *testing.T, mode string, cash float64, instruments ...*orm.Instrument) *ledgerRig {
	t.Helper()
	cfg := &config.Config{Leverage: 10, MarginMode: mode, WalletAmounts: map[string]float64{"USDT": cash}}
	rig := newLedgerRigForTest(t, cfg, instruments...)
	rig.deps.Core.SetCheckWallets(true)
	return rig
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-6 }

// The configuration levels: markets over accounts over the root, unset is cross, junk is refused.
func TestMarginModeResolution(t *testing.T) {
	cfg := &config.Config{MarginMode: "isolated",
		Accounts: map[string]*config.AccountConfig{"a": {MarginMode: "cross"}, "b": {}},
		Markets:  map[string]*config.MarketConfig{"m": {MarginMode: "isolated"}}}
	for _, c := range []struct {
		account, market, want string
		set                   bool
	}{{"a", "", "cross", true}, {"b", "", "isolated", true}, {"a", "m", "isolated", true}, {"zz", "", "isolated", true}} {
		if got, set := cfg.ExplicitMarginMode(c.account, c.market); got != c.want || set != c.set {
			t.Errorf("%s/%s = %s,%v want %s,%v", c.account, c.market, got, set, c.want, c.set)
		}
	}
	if got, set := (&config.Config{}).ExplicitMarginMode("a", "m"); got != config.MarginCross || set {
		t.Fatalf("unset = %s,%v, want cross,false", got, set)
	}
	if _, err := config.NormalizeMarginMode("Isolated "); err != nil {
		t.Fatal(err)
	}
	if _, err := config.NormalizeMarginMode("portfolio"); err == nil {
		t.Fatal("unknown margin mode accepted")
	}
}

// Admission and free funds: isolated free funds are the cash less the margins reserved at entry; the open profit
// or loss of the position does not move them, while cross free funds follow the mark.
func TestIsolatedFreeFundsIgnoreUnrealized(t *testing.T) {
	ins := ledgerInsForTest(1, "ISO/USDT:USDT", orm.KindPerp)
	free := map[string][3]float64{} // mode -> free funds at mark 100, 120, 90
	for _, mode := range []string{config.MarginCross, config.MarginIsolated} {
		rig := marginRig(t, mode, 1000, ins)
		rig.Open(t, ins, 100, &strat.EnterReq{Tag: "a", Amount: 5}) // notional 500, margin 50
		l := rig.wallets.Ledger()
		var row [3]float64
		for i, price := range []float64{100, 120, 90} {
			rig.at(rig.deps.Clock.TimeMS(), ins, price)
			l.Ver++
			row[i], _ = l.FreeFunds()
		}
		free[mode] = row
		if mode == config.MarginIsolated {
			if li := l.Lookup(ins.ID); li == nil || !li.Isolated {
				t.Fatal("instrument is not isolated")
			}
			if b := l.Balances()["USDT"]; !near(b.Margin, 50) {
				t.Fatalf("reserved margin follows the mark: %+v", b)
			}
		}
	}
	// cross: equity 1000 + unrealised - margin at the mark (5*price/10)
	if r := free[config.MarginCross]; !near(r[0], 950) || !near(r[1], 1100-60) || !near(r[2], 950-45) {
		t.Fatalf("cross free funds = %v", r)
	}
	// isolated: cash 1000 - reserved 50, whatever the mark does
	if r := free[config.MarginIsolated]; !near(r[0], 950) || !near(r[1], 950) || !near(r[2], 950) {
		t.Fatalf("isolated free funds = %v, want 950 at every mark", r)
	}
}

// Sizing against the funds: an explicit Amount is checked in both modes, and in isolated an open profit buys
// nothing (cross lets the entry through, isolated refuses it).
func TestIsolatedEntryAdmission(t *testing.T) {
	ins := ledgerInsForTest(1, "ISO/USDT:USDT", orm.KindPerp)
	for _, mode := range []string{config.MarginCross, config.MarginIsolated} {
		rig := marginRig(t, mode, 100, ins)
		first := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "first", Amount: 5}) // margin 50
		if first.Enter.Filled != 5 {
			t.Fatalf("%s: first entry filled %v", mode, first.Enter.Filled)
		}
		rig.at(rig.deps.Clock.TimeMS(), ins, 120) // +100 open profit
		rig.wallets.Ledger().Ver++
		second := rig.Open(t, ins, 120, &strat.EnterReq{Tag: "second", Amount: 10}) // margin 120
		switch mode {
		case config.MarginCross: // free = 200 - 60 = 140 covers 120
			if second.Enter.Filled != 10 || second.Reject() != "" {
				t.Fatalf("cross: second entry filled=%v reject=%q", second.Enter.Filled, second.Reject())
			}
		default: // free = 100 - 50 = 50: 50/120 is below min_open_rate
			if second.Enter.Filled != 0 || second.Reject() != ledger.RejectInsufficientFunds {
				t.Fatalf("isolated: second entry filled=%v reject=%q, want insufficient_funds", second.Enter.Filled, second.Reject())
			}
		}
	}
	// an explicit amount above the free cash is reduced, never booked in full (no v0.9.7 overdraft)
	rig := marginRig(t, config.MarginIsolated, 100, ins)
	od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "big", Amount: 15}) // needs 150 of 100
	if od.Enter.Filled != 10 || !near(rig.wallets.Ledger().Balances()["USDT"].Free, 0) {
		t.Fatalf("explicit amount over the free cash: filled=%v free=%v", od.Enter.Filled, rig.wallets.Ledger().Balances()["USDT"].Free)
	}
	// a stake sized from the base currency is admitted the same way
	rig = marginRig(t, config.MarginIsolated, 100, ins)
	od = rig.Open(t, ins, 100, &strat.EnterReq{Tag: "cost", LegalCost: 400}) // notional 400 = margin 40
	if !near(od.Enter.Filled, 4) || !near(rig.wallets.Ledger().Balances()["USDT"].Margin, 40) {
		t.Fatalf("stake sizing: filled=%v margin=%v", od.Enter.Filled, rig.wallets.Ledger().Balances()["USDT"].Margin)
	}
}

// An isolated position is liquidated alone when its margin plus its open result falls below its maintenance
// margin, loses no more than the margin it reserved, and the account carries on. Cross on the same prices keeps
// the position (the account equity still covers the maintenance margin).
func TestIsolatedLiquidationLimitsLossToMargin(t *testing.T) {
	a := ledgerInsForTest(1, "ISOA/USDT:USDT", orm.KindPerp)
	b := ledgerInsForTest(2, "ISOB/USDT:USDT", orm.KindPerp)
	rig := marginRig(t, config.MarginIsolated, 200, a, b)
	odA := rig.Open(t, a, 100, &strat.EnterReq{Tag: "a", Amount: 5}) // margin 50
	odB := rig.Open(t, b, 100, &strat.EnterReq{Tag: "b", Amount: 5}) // margin 50
	// a gaps down to 80: loss 100 > margin 50. b is untouched.
	if err := rig.bar(a, "1h", rig.deps.Clock.TimeMS(), 3_600_000, 100, 100, 80, 80); err != nil {
		t.Fatalf("isolated liquidation must not stop the run: %v", err)
	}
	if odA.Status != ormo.InOutStatusFullExit || odA.ExitTag != core.ExitTagLiquidation {
		t.Fatalf("a: status=%d tag=%q, want liquidated", odA.Status, odA.ExitTag)
	}
	if odB.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("b was closed with a: status=%d", odB.Status)
	}
	if !near(odA.Profit, -50) {
		t.Fatalf("a profit = %v, want exactly its margin -50", odA.Profit)
	}
	// cash 200 - 50 (a's margin lost); b's margin is still reserved
	l := rig.wallets.Ledger()
	if bal := l.Balances()["USDT"]; !near(bal.Free, 150-50) || !near(bal.Margin, 50) {
		t.Fatalf("balances after the liquidation: %+v, want free 100 margin 50", bal)
	}
	if v, err := l.Value(); err != nil || !near(v.Equity.InexactFloat64(), 150) {
		t.Fatalf("equity = %v (%v), want 150", v.Equity, err)
	}
	// the same gap in cross: the position stays, the account equity (200 - 100) still covers its maintenance margin
	cross := marginRig(t, config.MarginCross, 200, a, b)
	crossA := cross.Open(t, a, 100, &strat.EnterReq{Tag: "a", Amount: 5})
	if err := cross.bar(a, "1h", cross.deps.Clock.TimeMS(), 3_600_000, 100, 100, 80, 80); err != nil {
		t.Fatalf("cross: %v", err)
	}
	if crossA.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("cross: position status=%d, want it kept", crossA.Status)
	}
}

// A loss within the margin is not capped and a small adverse move does not liquidate.
func TestIsolatedLossWithinMarginIsKept(t *testing.T) {
	ins := ledgerInsForTest(1, "ISO/USDT:USDT", orm.KindPerp)
	rig := marginRig(t, config.MarginIsolated, 200, ins)
	od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "a", Amount: 5})
	if err := rig.bar(ins, "1h", rig.deps.Clock.TimeMS(), 3_600_000, 100, 100, 92, 92); err != nil {
		t.Fatal(err)
	}
	if od.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("liquidated at a 40 loss of a 50 margin: status=%d", od.Status)
	}
	rig.close(t, ins, 92, od)
	if !near(od.Profit, -40) || !near(rig.wallets.Ledger().Balances()["USDT"].Free, 160) {
		t.Fatalf("profit=%v cash=%v, want -40 / 160", od.Profit, rig.wallets.Ledger().Balances()["USDT"].Free)
	}
	if _, capped := od.Info["margin_cap"]; capped {
		t.Fatal("a loss within the margin was capped")
	}
}

// Funding settles against the account cash, not the position margin: the reserved margin and the liquidation
// test of the position do not change, the free cash does.
func TestIsolatedFundingSettlesAgainstCash(t *testing.T) {
	ins := ledgerInsForTest(1, "ISO/USDT:USDT", orm.KindPerp)
	rig := marginRig(t, config.MarginIsolated, 200, ins)
	rig.Open(t, ins, 100, &strat.EnterReq{Tag: "a", Amount: 5})
	l := rig.wallets.Ledger()
	li := l.Lookup(ins.ID)
	before, _ := l.FreeFunds()
	cash := l.Book().Cash("USDT").Available.InexactFloat64()
	if err := l.ApplyCash(li, ledger.EventFunding, -3, rig.deps.Clock.TimeMS()); err != nil {
		t.Fatal(err)
	}
	after, _ := l.FreeFunds()
	if got := l.Book().Cash("USDT").Available.InexactFloat64(); !near(got, cash-3) {
		t.Fatalf("cash %v -> %v, want -3", cash, got)
	}
	if !near(after, before-3) {
		t.Fatalf("free funds %v -> %v, want -3", before, after)
	}
	if margin, _ := l.IsolatedReserved(li, false); !near(margin, 50) {
		t.Fatalf("funding changed the reserved margin: %v", margin)
	}
	if due := l.IsolatedDue(); len(due) != 0 {
		t.Fatal("funding liquidated a position that is within its margin")
	}
}

// Spot and other fully paid instruments ignore margin_mode.
func TestMarginModeIgnoredBySpot(t *testing.T) {
	ins := ledgerInsForTest(1, "SPT/USDT", orm.KindSpot)
	rig := marginRig(t, config.MarginIsolated, 1000, ins)
	rig.Open(t, ins, 100, &strat.EnterReq{Tag: "a", Amount: 2})
	li := rig.wallets.Ledger().Lookup(ins.ID)
	if li == nil || li.Isolated || rig.wallets.Ledger().Isolated != 0 {
		t.Fatal("a fully paid instrument was registered as isolated")
	}
}

// A fully invested isolated account (nothing free) is not an account-wide liquidation: with no cross position
// there is no account requirement, only the per-position test.
func TestIsolatedFullyInvestedAccountIsNotLiquidated(t *testing.T) {
	ins := ledgerInsForTest(1, "ISO/USDT:USDT", orm.KindPerp)
	rig := marginRig(t, config.MarginIsolated, 100, ins)
	od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "all-in", Amount: 10}) // margin 100 = all the cash
	if free, _ := rig.wallets.Ledger().FreeFunds(); !near(free, 0) {
		t.Fatalf("free funds = %v, want 0", free)
	}
	if err := rig.bar(ins, "1h", rig.deps.Clock.TimeMS(), 3_600_000, 100, 100, 95, 95); err != nil {
		t.Fatalf("a fully invested isolated account was liquidated as a whole: %v", err)
	}
	if due, _, valued := rig.wallets.Ledger().LiquidationDue(); due || !valued {
		t.Fatalf("account liquidation due=%v valued=%v", due, valued)
	}
	if od.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("position status=%d, want kept (loss 50 of margin 100)", od.Status)
	}
}
