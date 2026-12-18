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

// An entry that fills at the open of a bar is valued with the closes known then: the close of the bar's end of an
// instrument processed earlier in the same bar is not known yet and must not lend its open profit to the entry.
func TestSameBarCloseMarkDoesNotLendFundsToEarlierEntry(t *testing.T) {
	a := ledgerInsForTest(301, "AAA/USDT:USDT", orm.KindPerp)
	b := ledgerInsForTest(302, "BBB/USDT:USDT", orm.KindPerp)
	rig := newLedgerRigForTest(t, &config.Config{Leverage: 2, BTNetCost: 15}, a, b)
	const hourMS = int64(3600 * 1000)
	prev := dtfStart - hourMS
	dtfBar(t, rig, a, "1h", prev, hourMS, 100, 100, 100, 100) // the closes known at the open of the next bar
	dtfBar(t, rig, b, "1h", prev, hourMS, 100, 100, 100, 100)
	rig.at(dtfStart, a, 100)
	// margin 9000 of the 10000 equity: about 1000 is free
	oa := rig.Open(t, a, 100, &strat.EnterReq{Tag: "hold", StratName: "rig", LegalCost: 18_000})
	rig.at(dtfStart, b, 100)
	// needs a margin of 3000: refused with 1000 free, filled in part at the 1900 that A's close of 110 would free
	ob, err := rig.mgr.EnterOrder(b, "1h", &strat.EnterReq{Tag: "ent", StratName: "rig", LegalCost: 6_000})
	if err != nil || ob == nil {
		t.Fatalf("enter: od=%v err=%v", ob, err)
	}
	dtfBar(t, rig, a, "1h", dtfStart, hourMS, 100, 110, 100, 110) // A first: its close is the bar's end
	dtfBar(t, rig, b, "1h", dtfStart, hourMS, 100, 100.1, 99.9, 100)
	if ob.Enter.Filled != 0 {
		t.Fatalf("entry filled %v at the bar's open on the profit that A only shows at the bar's close", ob.Enter.Filled)
	}
	if oa.Enter.Filled == 0 {
		t.Fatal("fixture: A was not held")
	}
}

// Spot: the cash a sale frees later in the bar is not there for another instrument's purchase at the open.
func TestSameBarSaleDoesNotFundEarlierPurchase(t *testing.T) {
	a := ledgerInsForTest(311, "AAA/USDT", orm.KindSpot)
	b := ledgerInsForTest(312, "BBB/USDT", orm.KindSpot)
	rig := newLedgerRigForTest(t, &config.Config{Leverage: 1, BTNetCost: 15}, a, b)
	const hourMS = int64(3600 * 1000)
	rig.at(dtfStart, a, 100)
	// 8000 of the 10000 cash is spent on A, which is sold at 100.5 later in the bar
	oa, err := rig.mgr.EnterOrder(a, "1h", &strat.EnterReq{Tag: "hold", StratName: "rig", LegalCost: 8_000, TakeProfit: 100.5})
	if err != nil || oa == nil {
		t.Fatalf("enter A: od=%v err=%v", oa, err)
	}
	rig.at(dtfStart, b, 100)
	ob, err := rig.mgr.EnterOrder(b, "1h", &strat.EnterReq{Tag: "ent", StratName: "rig", LegalCost: 5_000})
	if err != nil || ob == nil {
		t.Fatalf("enter B: od=%v err=%v", ob, err)
	}
	dtfBar(t, rig, a, "1h", dtfStart, hourMS, 100, 101, 99.9, 100.8)
	dtfBar(t, rig, b, "1h", dtfStart, hourMS, 100, 100.1, 99.9, 100)
	if oa.Status != ormo.InOutStatusFullExit {
		t.Fatalf("fixture: A not sold in the bar, status=%d", oa.Status)
	}
	if ob.Enter.Filled != 0 {
		t.Fatalf("purchase filled %v at the bar's open with the cash A's sale frees later in the bar", ob.Enter.Filled)
	}
}

// A take-profit of an entry that just filled happens at its own point of the bar's price path: a strategy that
// cancels the sibling pending order when the take-profit fills must not do so before the path reaches the
// sibling's trigger.
func TestProtectionFillOfNewEntryDoesNotCancelEarlierSibling(t *testing.T) {
	rig, btc := dtfRig(t)
	const hourMS = int64(3600 * 1000)
	rig.at(dtfStart, btc, 100)
	buy, err := rig.mgr.EnterOrder(btc, "1h", &strat.EnterReq{Tag: "buy", StratName: "rig", Stop: 100.07, Amount: 1, TakeProfit: 100.8})
	if err != nil || buy == nil {
		t.Fatalf("enter buy: %v %v", buy, err)
	}
	sell, err := rig.mgr.EnterOrder(btc, "1h", &strat.EnterReq{Tag: "sell", StratName: "rig", Short: true, Stop: 99.93, Amount: 1})
	if err != nil || sell == nil {
		t.Fatalf("enter sell: %v %v", sell, err)
	}
	rig.deps.Strategies.AccOdSubs["default"] = append(rig.deps.Strategies.AccOdSubs["default"],
		func(acc string, od *ormo.InOutOrder, chg int) {
			if chg == strat.OdChgExitFill && od.EnterTag == "buy" {
				_ = rig.mgr.ExitAndFill([]*ormo.InOutOrder{sell}, &strat.ExitReq{Tag: "oco", Dirt: core.OdDirtBoth, UnFillOnly: true, Force: true})
			}
		})
	// path: open 100 -> up to 100.15 (buy stop) -> down to 99.5 (sell stop) -> up to 101 (take-profit) -> 100.9
	dtfBar(t, rig, btc, "1h", dtfStart, hourMS, 100, 101, 99.5, 100.9)
	if buy.Status != ormo.InOutStatusFullExit || buy.ExitTag == "" {
		t.Fatalf("buy not taken profit: status=%d exit=%q", buy.Status, buy.ExitTag)
	}
	if sell.Enter.Filled == 0 {
		t.Fatalf("sell stop (reached before the take-profit) was cancelled by the later take-profit callback: status=%d exit=%q", sell.Status, sell.ExitTag)
	}
}

// A limit order that already crosses the reference price when it is placed takes liquidity: it fills at the market
// (the open) with the taker fee and slippage. A limit order resting beyond the price keeps the maker fee.
func TestMarketableLimitPaysTakerFee(t *testing.T) {
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	btc.Maker, btc.Taker = 0.0002, 0.0005
	rig := newLedgerRigForTest(t, &config.Config{Leverage: 2, BTNetCost: 15, BTSlippageBps: 2}, btc)
	const hourMS = int64(3600 * 1000)
	rig.at(dtfStart, btc, 100)
	hit, err := rig.mgr.EnterOrder(btc, "1h", &strat.EnterReq{Tag: "mkt", StratName: "rig", Limit: 101, Amount: 1})
	if err != nil || hit == nil {
		t.Fatalf("enter: %v %v", hit, err)
	}
	rest, err := rig.mgr.EnterOrder(btc, "1h", &strat.EnterReq{Tag: "rest", StratName: "rig", Limit: 99.5, Amount: 1})
	if err != nil || rest == nil {
		t.Fatalf("enter: %v %v", rest, err)
	}
	dtfBar(t, rig, btc, "1h", dtfStart, hourMS, 100, 100.5, 99, 100.2)
	if hit.Enter.Filled == 0 || rest.Enter.Filled == 0 {
		t.Fatalf("fixture: filled hit=%v rest=%v", hit.Enter.Filled, rest.Enter.Filled)
	}
	if want := 100 * (1 + 0.0002); hit.Enter.Average < want-1e-9 || hit.Enter.Average > 101 {
		t.Fatalf("marketable limit filled at %v, want the open with taker slippage (%v) within its limit", hit.Enter.Average, want)
	}
	if rate := hit.Enter.Fee / (hit.Enter.Average * hit.Enter.Filled); rate < 0.00049 || rate > 0.00051 {
		t.Fatalf("marketable limit fee rate %v, want taker 0.0005", rate)
	}
	if rate := rest.Enter.Fee / (rest.Enter.Average * rest.Enter.Filled); rate < 0.00019 || rate > 0.00021 {
		t.Fatalf("resting limit fee rate %v, want maker 0.0002", rate)
	}
}
