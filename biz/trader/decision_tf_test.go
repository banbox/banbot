package trader

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// An order decided in an auxiliary (finer) callback of a coarse run timeframe is matched on bars of that finer
// timeframe, never on the synthetic path of the closed coarse bar that contains the decision: that bar's high, low
// and close did not exist at the decision time.
const (
	dtfStart = int64(1_704_067_200_000) // 2024-01-01 00:00 UTC, an open of a 4h bar
	dtf4h    = int64(4 * 3600 * 1000)
	dtf1m    = int64(60 * 1000)
)

func dtfRig(t *testing.T) (*ledgerRig, *orm.Instrument) {
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	return newLedgerRigForTest(t, &config.Config{Leverage: 2, BTNetCost: 15}, btc), btc
}

func dtfBar(t *testing.T, rig *ledgerRig, ins *orm.Instrument, tf string, ms, tfMS int64, o, h, l, c float64) {
	t.Helper()
	if err := rig.bar(ins, tf, ms, tfMS, o, h, l, c); err != nil {
		t.Fatal(err)
	}
}

// The 4h bar is O100 H130 L90 C128 (known at its end); the decision is made at minute 10 where the price is 100.
func TestDecisionOnFineBarFillsOnFineBars(t *testing.T) {
	rig, btc := dtfRig(t)
	decideMS := dtfStart + 10*dtf1m
	rig.at(decideMS, btc, 100)
	od, err := rig.mgr.EnterOrder(btc, "4h", &strat.EnterReq{Tag: "ent", StratName: "rig", Amount: 1, DecisionTF: "1m"})
	if err != nil || od == nil {
		t.Fatalf("enter: od=%v err=%v", od, err)
	}
	// the matching timeframe of the order is the decision timeframe, also on a coarse bar event
	coarse := &orm.DataSeries{Ins: btc, Sid: btc.ID, TimeFrame: "4h", TimeMS: dtfStart, EndMS: dtfStart + dtf4h}
	if tf := rig.mgr.EffectiveMatchTimeFrame(od, &orm.DataSeries{Ins: btc, Sid: btc.ID, TimeFrame: "1m"}); tf != "1m" {
		t.Fatalf("match timeframe on a 1m event = %q, want 1m", tf)
	}
	// the 1m bar ending at the decision does not match; the next one does, inside its own range, after the decision
	dtfBar(t, rig, btc, "1m", decideMS-dtf1m, dtf1m, 99.8, 100.2, 99.7, 100)
	if od.Enter.Filled != 0 {
		t.Fatal("order filled on the bar that closed at the decision time")
	}
	dtfBar(t, rig, btc, "1m", decideMS, dtf1m, 100.1, 100.6, 99.9, 100.4)
	if od.Enter.Filled != 1 {
		t.Fatalf("order not filled on the first 1m bar after the decision: filled=%v status=%d", od.Enter.Filled, od.Status)
	}
	if px := od.Enter.Average; px < 99.9 || px > 100.6 {
		t.Fatalf("fill price %v outside the range [99.9, 100.6] of the first bar after the decision", px)
	}
	if at := od.Enter.UpdateAt; at < decideMS || at >= decideMS+dtf1m {
		t.Fatalf("fill time %d not inside the bar after the decision [%d, %d)", at, decideMS, decideMS+dtf1m)
	}
	// the coarse bar closing later (high 130, low 90) must not touch the filled order's entry
	if tf := rig.mgr.EffectiveMatchTimeFrame(od, coarse); tf != "1m" {
		t.Fatalf("match timeframe on the 4h event = %q, want 1m", tf)
	}
	avg, at := od.Enter.Average, od.Enter.UpdateAt
	dtfBar(t, rig, btc, "4h", dtfStart, dtf4h, 100, 130, 90, 128)
	if od.Enter.Average != avg || od.Enter.UpdateAt != at {
		t.Fatal("the closed 4h bar changed the fill")
	}
}

// Without a decision timeframe (the run timeframe callback) the order is matched on the run timeframe as before.
func TestRunTimeframeOrderIsStillMatchedOnRunTimeframe(t *testing.T) {
	rig, btc := dtfRig(t)
	rig.at(dtfStart, btc, 100)
	od, err := rig.mgr.EnterOrder(btc, "4h", &strat.EnterReq{Tag: "ent", StratName: "rig", Amount: 1})
	if err != nil || od == nil {
		t.Fatalf("enter: od=%v err=%v", od, err)
	}
	dtfBar(t, rig, btc, "1m", dtfStart, dtf1m, 100, 101, 99, 100)
	if od.Enter.Filled != 0 {
		t.Fatal("a run timeframe order was matched on a 1m bar")
	}
	dtfBar(t, rig, btc, "4h", dtfStart, dtf4h, 100, 130, 90, 128)
	if od.Enter.Filled != 1 {
		t.Fatalf("run timeframe order not filled on the 4h bar: filled=%v", od.Enter.Filled)
	}
}

// A decision on another instrument's finer series has no finer bars of this instrument to fill on: the order waits
// for the next coarse bar and fills from its open instead of from the path of the bar that already closed.
func TestDecisionWithoutFineBarsFillsFromNextCoarseBar(t *testing.T) {
	rig, btc := dtfRig(t)
	decideMS := dtfStart + 10*dtf1m
	rig.at(decideMS, btc, 100)
	od, err := rig.mgr.EnterOrder(btc, "4h", &strat.EnterReq{Tag: "ent", StratName: "rig", Amount: 1, DecisionTF: "1m"})
	if err != nil || od == nil {
		t.Fatalf("enter: od=%v err=%v", od, err)
	}
	dtfBar(t, rig, btc, "4h", dtfStart, dtf4h, 100, 130, 90, 128)
	if od.Enter.Filled != 0 {
		t.Fatalf("order decided inside the 4h bar filled from that bar's path at %v", od.Enter.Average)
	}
	next := dtfStart + dtf4h
	dtfBar(t, rig, btc, "4h", next, dtf4h, 128, 140, 120, 135)
	if od.Enter.Filled != 1 {
		t.Fatal("order not filled on the next 4h bar")
	}
	if at := od.Enter.UpdateAt; at < next || at >= next+dtf4h {
		t.Fatalf("fill time %d not inside the bar after the decision [%d, %d)", at, next, next+dtf4h)
	}
}

// An exit decided on a fine bar of a position held on the coarse run timeframe fills on the following fine bar.
func TestExitDecisionOnFineBarFillsOnFineBars(t *testing.T) {
	rig, btc := dtfRig(t)
	rig.at(dtfStart, btc, 100)
	od := rig.Open(t, btc, 100, &strat.EnterReq{Tag: "ent", StratName: "rig", Amount: 1})
	decideMS := dtfStart + dtf4h + 20*dtf1m
	rig.at(decideMS, btc, 110)
	exited, err := rig.mgr.ExitOpenOrders(btc.Symbol, &strat.ExitReq{Tag: "ext", StratName: "rig", Dirt: core.OdDirtBoth, DecisionTF: "1m"})
	if err != nil || len(exited) != 1 {
		t.Fatalf("exit: n=%d err=%v", len(exited), err)
	}
	dtfBar(t, rig, btc, "1m", decideMS, dtf1m, 110.1, 110.4, 109.8, 110)
	if od.Status != ormo.InOutStatusFullExit {
		t.Fatalf("exit not filled on the first 1m bar after the decision: status=%d", od.Status)
	}
	if px := od.Exit.Average; px < 109.8 || px > 110.4 {
		t.Fatalf("exit price %v outside the range [109.8, 110.4] of the first bar after the decision", px)
	}
	if at := od.Exit.UpdateAt; at < decideMS || at >= decideMS+dtf1m {
		t.Fatalf("exit time %d not inside the bar after the decision [%d, %d)", at, decideMS, decideMS+dtf1m)
	}
}

// Entries of several instruments fill at the same time into a bar and share the account's margin. A take-profit that
// hits later in the bar frees margin only from its own time on, not for the entries of the other instruments that
// fill at the open of the bar, even though the bar of that instrument is processed first.
func TestSameBarTakeProfitDoesNotFundEarlierEntries(t *testing.T) {
	var inss []*orm.Instrument
	for i, sym := range []string{"AAA/USDT:USDT", "BBB/USDT:USDT", "CCC/USDT:USDT"} {
		inss = append(inss, ledgerInsForTest(int32(201+i), sym, orm.KindPerp))
	}
	rig := newLedgerRigForTest(t, &config.Config{Leverage: 2, BTNetCost: 15}, inss...)
	const hourMS = int64(3600 * 1000)
	var ods []*ormo.InOutOrder
	for _, ins := range inss {
		rig.at(dtfStart, ins, 100)
		// notional = the whole equity: at leverage 2 only two of the three fit
		od, err := rig.mgr.EnterOrder(ins, "1h", &strat.EnterReq{Tag: "ent", StratName: "rig", LegalCost: 10_000, TakeProfit: 100.5})
		if err != nil || od == nil {
			t.Fatalf("enter %s: od=%v err=%v", ins.Symbol, od, err)
		}
		ods = append(ods, od)
	}
	for _, ins := range inss { // bar of each instrument, one after the other, as the feeder delivers them
		dtfBar(t, rig, ins, "1h", dtfStart, hourMS, 100, 101, 99.9, 100.8)
	}
	entered := 0
	for _, od := range ods {
		if od.Enter.Filled > 0 {
			entered++
			if od.Status != ormo.InOutStatusFullExit || od.ExitTag != core.ExitTagTakeProfit {
				t.Fatalf("%s: status=%d exit=%q, want take profit in the bar", od.Symbol, od.Status, od.ExitTag)
			}
			if od.Exit.UpdateAt <= od.Enter.UpdateAt {
				t.Fatalf("%s: take profit at %d not after its entry at %d", od.Symbol, od.Exit.UpdateAt, od.Enter.UpdateAt)
			}
		}
	}
	if entered != 2 {
		t.Fatalf("%d entries filled with margin for 2, the take-profits of the bar must not fund the third", entered)
	}
	// the next bar's entries do see the margin freed by then
	for _, ins := range inss {
		rig.at(dtfStart+hourMS, ins, 100)
		od, err := rig.mgr.EnterOrder(ins, "1h", &strat.EnterReq{Tag: "ent2", StratName: "rig", LegalCost: 4_000})
		if err != nil || od == nil {
			t.Fatalf("second enter %s: od=%v err=%v", ins.Symbol, od, err)
		}
		ods = append(ods, od)
	}
	for _, ins := range inss {
		dtfBar(t, rig, ins, "1h", dtfStart+hourMS, hourMS, 100, 100.2, 99.9, 100.1)
	}
	for _, od := range ods[3:] {
		if od.Enter.Filled == 0 {
			t.Fatalf("%s: entry in the next bar rejected although the margin is free", od.Symbol)
		}
	}
}
