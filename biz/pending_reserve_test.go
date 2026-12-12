package biz

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rule"
	"github.com/banbox/banbot/strat"
)

// feeInsForTest is a perpetual charging 0.1% of the notional on every fill.
func feeInsForTest(id int32, symbol string) *orm.Instrument {
	ins := ledgerInsForTest(id, symbol, orm.KindPerp)
	ins.Fees = orm.InsFees{Source: rule.SourceAccount, RatesKnown: true,
		Items: []rule.SpecFee{{Type: rule.FeeCommission, Basis: "notional", Rate: 0.001}}}
	return ins
}

// availableOf is the strategy-visible available balance of the rig's account, from its open orders.
func (r *ledgerRig) availableOf(t testing.TB) float64 {
	t.Helper()
	openMap, lock := r.deps.Orders.GetOpenODs("default")
	lock.Lock()
	open := snapshotOpenOrdersSlice(openMap)
	lock.Unlock()
	m := r.wallets.AccountMetrics(open, true)
	if !m.Valid {
		t.Fatal("account metrics are not valid")
	}
	return m.Available
}

func (r *ledgerRig) enter(t testing.TB, ins *orm.Instrument, price float64, req *strat.EnterReq) *ormo.InOutOrder {
	t.Helper()
	r.deps.Market.Prices.SetBarPriceAt(r.deps.Clock.TimeMS(), ins, price)
	req.StratName = "rig"
	od, err := r.mgr.EnterOrder(ins, "1h", req)
	if err != nil || od == nil {
		t.Fatalf("enter %s: od=%v err=%v", ins.Symbol, od, err)
	}
	return od
}

// Entries created but not yet filled hold their funds (initial margin + entry fee) in the available balance
// the strategies read, in cross and isolated: a fill, a rejection and a cancellation each release the hold.
func TestPendingEntriesReserveAvailableBalance(t *testing.T) {
	for _, mode := range []string{config.MarginCross, config.MarginIsolated} {
		t.Run(mode, func(t *testing.T) {
			a := feeInsForTest(1, "PA/USDT:USDT")
			b := feeInsForTest(2, "PB/USDT:USDT")
			c := feeInsForTest(3, "PC/USDT:USDT")
			rig := marginRig(t, mode, 1000, a, b, c)
			// register the instruments at their marks
			for _, ins := range []*orm.Instrument{a, b, c} {
				rig.at(rig.deps.Clock.TimeMS(), ins, 100)
			}
			if got := rig.availableOf(t); !near(got, 1000) {
				t.Fatalf("empty account available = %v, want 1000", got)
			}
			// 5 units at 100, leverage 10: margin 50 + fee 0.5
			odA := rig.enter(t, a, 100, &strat.EnterReq{Tag: "a", Amount: 5, Leverage: 10})
			if got := rig.availableOf(t); !near(got, 1000-50.5) {
				t.Fatalf("one pending entry: available = %v, want 949.5", got)
			}
			// 400 of notional (4 units): margin 40 + fee 0.4
			odB := rig.enter(t, b, 100, &strat.EnterReq{Tag: "b", LegalCost: 400, Leverage: 10})
			// an entry far beyond the funds: reserved as asked, released when the fill is refused
			odC := rig.enter(t, c, 100, &strat.EnterReq{Tag: "c", Amount: 500, Leverage: 10}) // margin 5000 + fee 50
			if got := rig.availableOf(t); got != 0 {                                          // 90.9 + 5050 held of 1000: the reading floors at 0
				t.Fatalf("three pending entries: available = %v, want 0", got)
			}
			// the refused fill (insufficient_funds, margin 5000 of ~909) releases C
			now := rig.deps.Clock.TimeMS()
			if err := rig.mgr.fillPendingEnter(odC, 100, now); err != nil {
				t.Fatal(err)
			}
			if odC.Reject() != execution.RejectInsufficientFunds {
				t.Fatalf("c reject = %q, want insufficient_funds", odC.Reject())
			}
			if got := rig.availableOf(t); !near(got, 1000-50.5-40.4) {
				t.Fatalf("after the rejection: available = %v, want 909.1", got)
			}
			// A fills: its margin and fee move from the hold to the ledger, nothing is counted twice
			if err := rig.mgr.fillPendingEnter(odA, 100, now); err != nil {
				t.Fatal(err)
			}
			if got := rig.availableOf(t); !near(got, 1000-0.5-50-40.4) {
				t.Fatalf("after A filled: available = %v, want 909.1", got)
			}
			// B is cancelled before its fill: the hold is released
			if err := rig.mgr.localExit(odB, now, core.ExitTagCancel, odB.InitPrice, "cancel", ""); err != nil {
				t.Fatal(err)
			}
			if got := rig.availableOf(t); !near(got, 1000-0.5-50) {
				t.Fatalf("after B was cancelled: available = %v, want 949.5", got)
			}
		})
	}
}

// The hold is on the strategy-visible balance only: the entry's own fill check still sees all the funds, so
// the pending entries do not refuse one another.
func TestPendingReserveDoesNotBlockFills(t *testing.T) {
	a := feeInsForTest(1, "PA/USDT:USDT")
	b := feeInsForTest(2, "PB/USDT:USDT")
	rig := marginRig(t, config.MarginCross, 100, a, b)
	rig.at(rig.deps.Clock.TimeMS(), a, 100)
	rig.at(rig.deps.Clock.TimeMS(), b, 100)
	odA := rig.enter(t, a, 100, &strat.EnterReq{Tag: "a", Amount: 5, Leverage: 10}) // 50.5
	odB := rig.enter(t, b, 100, &strat.EnterReq{Tag: "b", Amount: 4, Leverage: 10}) // 40.4
	now := rig.deps.Clock.TimeMS()
	for _, od := range []*ormo.InOutOrder{odA, odB} {
		if err := rig.mgr.fillPendingEnter(od, 100, now); err != nil {
			t.Fatal(err)
		}
		if od.Reject() != "" || od.Enter.Filled == 0 {
			t.Fatalf("%s: filled=%v reject=%q", od.Symbol, od.Enter.Filled, od.Reject())
		}
	}
}

// Isolated available balance with fees, one losing and one winning position, against hand-computed values:
// cash - reserved margins (at each entry price and leverage), the entry fees paid once, no open result.
func TestIsolatedAvailableBalanceWithFeesAndMixedResults(t *testing.T) {
	a := feeInsForTest(1, "IA/USDT:USDT")
	b := feeInsForTest(2, "IB/USDT:USDT")
	// long A 5 @100 (margin 50, fee 0.5), short B 4 @100 (margin 40, fee 0.4): cash 999.1
	// at 90: A -50, B +40; cross equity 989.1, margin at the mark 45 + 36
	cases := []struct {
		mode                              string
		entries, moved, closed, closedCsh float64
	}{
		// isolated: cash - reserved margins. After A closes at 90 (fee 0.45, cash 948.65) only B's 40 is reserved.
		{config.MarginIsolated, 999.1 - 90, 999.1 - 90, 948.65 - 40, 948.65},
		// cross: equity - margin at the mark. After the close: equity 948.65 + 40, margin 36.
		{config.MarginCross, 999.1 - 90, 989.1 - 81, 948.65 + 40 - 36, 948.65},
	}
	for _, c := range cases {
		t.Run(c.mode, func(t *testing.T) {
			rig := marginRig(t, c.mode, 1000, a, b)
			odA := rig.open(t, a, 100, &strat.EnterReq{Tag: "a", Amount: 5, Leverage: 10})
			rig.open(t, b, 100, &strat.EnterReq{Tag: "b", Amount: 4, Short: true, Leverage: 10})
			read := func() float64 { rig.wallets.Ledger().ver++; return rig.availableOf(t) }
			if got := read(); !near(got, c.entries) {
				t.Fatalf("after the entries: available = %v, want %v", got, c.entries)
			}
			if bal := rig.wallets.Ledger().Balances()["USDT"]; !near(bal.Free+bal.Margin, 999.1) {
				t.Fatalf("cash = %v, want 999.1 (both entry fees once)", bal.Free+bal.Margin)
			}
			rig.at(rig.deps.Clock.TimeMS(), a, 90)
			rig.at(rig.deps.Clock.TimeMS(), b, 90)
			if got := read(); !near(got, c.moved) {
				t.Fatalf("after the move: available = %v, want %v", got, c.moved)
			}
			rig.close(t, a, 90, odA)
			rig.at(rig.deps.Clock.TimeMS(), b, 90)
			if bal := rig.wallets.Ledger().Balances()["USDT"]; !near(bal.Free+bal.Margin, c.closedCsh) {
				t.Fatalf("cash after closing A = %v, want %v", bal.Free+bal.Margin, c.closedCsh)
			}
			if got := read(); !near(got, c.closed) {
				t.Fatalf("after closing A: available = %v, want %v", got, c.closed)
			}
		})
	}
}
