package trader

import (
	"math/rand"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

type ibpCase struct {
	short                     bool
	stop, sl, tp              float64
	open, high, low, closeVal float64
	callback, activation      float64
}

// ibpRun enters a stop order with protections, feeds one 1h bar and returns the order and the per-unit result at
// the exit price (or the bar's close when it is still open).
func ibpRun(t *testing.T, policy, compat string, c ibpCase) (*ormo.InOutOrder, float64) {
	t.Helper()
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	rig := newLedgerRigForTest(t, &config.Config{Leverage: 2, BTNetCost: 15, BTIntrabarPolicy: policy, BTCompat: compat}, btc)
	const hourMS = int64(3600 * 1000)
	rig.at(dtfStart, btc, c.open)
	od, err := rig.mgr.EnterOrder(btc, "1h", &strat.EnterReq{Tag: "e", StratName: "rig", Short: c.short, Stop: c.stop, Amount: 1, StopLoss: c.sl, TakeProfit: c.tp, CallbackPct: c.callback, ActivationPrice: c.activation})
	if err != nil || od == nil {
		t.Fatalf("enter: %v %v", od, err)
	}
	dtfBar(t, rig, btc, "1h", dtfStart, hourMS, c.open, c.high, c.low, c.closeVal)
	if od.Enter == nil || od.Enter.Filled == 0 {
		return od, 0
	}
	exit := c.closeVal
	if od.Exit != nil && od.Status == ormo.InOutStatusFullExit {
		exit = od.Exit.Average
	}
	if c.short {
		return od, od.Enter.Average - exit
	}
	return od, exit - od.Enter.Average
}

// Buy Stop 104 with SL 96 and TP 108 in a rising bar O100 H110 L94 C108: the colour path goes low first, so the
// low is before the entry and the take-profit fills; the adverse policy takes the low as after the entry.
func TestIntrabarPolicyStopEntryWithBothProtections(t *testing.T) {
	c := ibpCase{stop: 104, sl: 96, tp: 108, open: 100, high: 110, low: 94, closeVal: 108}
	leg, _ := ibpRun(t, "legacy", "", c)
	if leg.ExitTag != "take_profit" && leg.ExitTag != "tp" && leg.Exit.Average < 107.9 {
		t.Fatalf("legacy: exit=%q avg=%v, want the take-profit on the colour path", leg.ExitTag, leg.Exit.Average)
	}
	adv, _ := ibpRun(t, "adverse", "", c)
	if adv.Status != ormo.InOutStatusFullExit || adv.Exit.Average > 96.01 {
		t.Fatalf("adverse: status=%d exit=%v, want the stop-loss at 96", adv.Status, adv.Exit)
	}
	// bt_compat v0.9 is always legacy
	cmp, _ := ibpRun(t, "adverse", config.BtCompatV09, c)
	if cmp.Exit == nil || cmp.Exit.Average < 107.9 {
		t.Fatalf("compat v0.9: exit=%v, want legacy (take-profit)", cmp.Exit)
	}
	// a bar whose range does not reach the stop-loss is not changed
	u := ibpCase{stop: 104, sl: 90, tp: 108, open: 100, high: 110, low: 94, closeVal: 108}
	a, _ := ibpRun(t, "legacy", "", u)
	b, _ := ibpRun(t, "adverse", "", u)
	if a.Exit == nil || b.Exit == nil || a.Exit.Average != b.Exit.Average || a.Exit.UpdateAt != b.Exit.UpdateAt {
		t.Fatalf("unambiguous bar changed: legacy=%v adverse=%v", a.Exit, b.Exit)
	}
}

// A trailing stop activates after the bar, so a take-profit of the entry bar normally cannot be preceded by a
// pullback; the adverse policy lets the bar's range arm it at the activation price.
func TestIntrabarPolicyTrailingArmedInBar(t *testing.T) {
	c := ibpCase{stop: 104, tp: 108, open: 100, high: 110, low: 94, closeVal: 108, callback: 0.5, activation: 106}
	leg, _ := ibpRun(t, "legacy", "", c)
	if leg.Exit == nil || leg.Exit.Average < 107.9 {
		t.Fatalf("legacy: exit=%v, want the take-profit", leg.Exit)
	}
	adv, _ := ibpRun(t, "adverse", "", c)
	want := 106 * (1 - 0.005)
	if adv.Status != ormo.InOutStatusFullExit || adv.Exit.Average > want+0.01 || adv.Exit.Average < want-0.5 {
		t.Fatalf("adverse: status=%d exit=%v, want the trailing stop at %v", adv.Status, adv.Exit, want)
	}
	// a bar that never reaches the activation price is not changed
	c.activation = 120
	a, _ := ibpRun(t, "legacy", "", c)
	b, _ := ibpRun(t, "adverse", "", c)
	if a.Exit == nil || b.Exit == nil || a.Exit.Average != b.Exit.Average {
		t.Fatalf("unreached activation changed the result: %v vs %v", a.Exit, b.Exit)
	}
}

// Random bars and orders: the adverse result for the position is never better than the legacy one.
func TestIntrabarPolicyNeverMoreOptimistic(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	changed := 0
	for i := 0; i < 150; i++ {
		low := 90 + rng.Float64()*8
		high := 102 + rng.Float64()*10
		pick := func() float64 { return low + rng.Float64()*(high-low) }
		c := ibpCase{short: rng.Intn(2) == 0, open: 100, high: high, low: low, closeVal: pick()}
		if c.short {
			c.stop = 100 - rng.Float64()*(100-low)
			c.sl = c.stop + 0.5 + rng.Float64()*6
			c.tp = c.stop - 0.5 - rng.Float64()*6
		} else {
			c.stop = 100 + rng.Float64()*(high-100)
			c.sl = c.stop - 0.5 - rng.Float64()*6
			c.tp = c.stop + 0.5 + rng.Float64()*6
		}
		if rng.Intn(3) == 0 {
			c.callback = 0.1 + rng.Float64()
			c.activation = c.stop * (1 + 0.01*rng.Float64())
			if c.short {
				c.activation = c.stop * (1 - 0.01*rng.Float64())
			}
		}
		_, a := ibpRun(t, "legacy", "", c)
		_, b := ibpRun(t, "adverse", "", c)
		if b > a+1e-9 {
			t.Fatalf("case %+v: adverse %v better than legacy %v", c, b, a)
		}
		if b < a-1e-9 {
			changed++
		}
	}
	if changed == 0 {
		t.Fatal("fixture: adverse never differed from legacy")
	}
}
