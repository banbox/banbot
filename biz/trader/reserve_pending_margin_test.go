package trader

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// stackPending places n deep limit buys of notional 500 each and returns the accepted ones.
func stackPending(t *testing.T, cfg *config.Config, n int) (accepted []*ormo.InOutOrder, rig *ledgerRig, btc *orm.Instrument) {
	t.Helper()
	btc = ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	rig = newLedgerRigForTest(t, cfg, btc)
	rig.at(dtfStart, btc, 100)
	for i := 0; i < n; i++ {
		od, err := rig.mgr.EnterOrder(btc, "1h", &strat.EnterReq{Tag: "grid", StratName: "rig", Limit: 50, Amount: 10, StopBars: 100})
		if err == nil && od != nil {
			accepted = append(accepted, od)
		}
	}
	return accepted, rig, btc
}

// Unfilled limit orders hold their margin and fee when the optional strict mode bt_reserve_pending_margin is on: the notional waiting for a
// fill never exceeds wallet x leverage, and a cancelled order frees its share. Off (default, by design) the strategy can stack
// orders without bound; bt_compat v0.9 never reserves.
func TestReservePendingMarginCapsStackedLimitOrders(t *testing.T) {
	const wallet, lev, notional = 10_000.0, 2.0, 500.0
	on, rig, btc := stackPending(t, &config.Config{Leverage: lev, BTNetCost: 15, BTReservePendingMargin: true}, 60)
	if len(on) == 0 || float64(len(on))*notional > wallet*lev {
		t.Fatalf("on: %d pending orders of %v notional exceed wallet x leverage %v", len(on), notional, wallet*lev)
	}
	if len(on) == 60 {
		t.Fatal("on: no order was refused")
	}
	// the refusal is counted with its own code
	if n := rig.deps.Strategies.RejectCounts()["insufficient_funds_pending"]; n != 60-len(on) {
		t.Fatalf("rejectCounts[insufficient_funds_pending]=%d, want %d", n, 60-len(on))
	}
	// cancelling the pending orders releases the reservation
	if err := rig.mgr.ExitAndFill(on, &strat.ExitReq{Tag: "cancel", Dirt: core.OdDirtBoth, UnFillOnly: true, Force: true}); err != nil {
		t.Fatal(err)
	}
	if od, err := rig.mgr.EnterOrder(btc, "1h", &strat.EnterReq{Tag: "again", StratName: "rig", Limit: 50, Amount: 10, StopBars: 100}); err != nil || od == nil {
		t.Fatalf("after cancelling the reservation is not released: od=%v err=%v", od, err)
	}

	off, _, _ := stackPending(t, &config.Config{Leverage: lev, BTNetCost: 15}, 60)
	if len(off) != 60 || float64(len(off))*notional <= wallet*lev {
		t.Fatalf("off: %d accepted, want all 60 (more than wallet x leverage)", len(off))
	}
	compat, _, _ := stackPending(t, &config.Config{Leverage: lev, BTNetCost: 15, BTReservePendingMargin: true, BTCompat: config.BtCompatV09}, 60)
	if len(compat) != 60 {
		t.Fatalf("bt_compat v0.9: %d accepted, want all 60", len(compat))
	}
}
