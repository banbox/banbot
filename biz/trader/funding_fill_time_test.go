package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// Funding follows the time a position was really held when its fills are dated inside coarse bars. An order
// is decided at a bar close and filled a few seconds into the next bar, while that bar is only fed at its end;
// venue settlement times carry a few milliseconds of jitter. The position pays exactly the settlements in
// (entry fill, exit fill]:
//   - the first order of an instrument is not short of the settlements of its entry bar (the instrument is
//     registered in the ledger when the bar is already over),
//   - a settlement a few milliseconds after a bar boundary is charged to the position that was held through
//     it, not to the one opened seconds later on that boundary,
//   - nothing is charged before the entry or after the exit.
func TestRealFundingFollowsFillTimeInsideBars(t *testing.T) {
	const (
		dayMS  = int64(86400 * 1000)
		stepMS = int64(8 * 3600 * 1000)
		d0     = int64(1704067200000)
		d1     = d0 + dayMS
		d2     = d1 + dayMS
		d3     = d2 + dayMS
	)
	btc := ledgerInsForTest(101, "BTC/USDT:USDT", orm.KindPerp)
	rig := newLedgerRigForTest(t, &config.Config{Leverage: 2, BTNetCost: 15}, btc)
	row := func(endMS int64, rate float64) *orm.DataRecord {
		return &orm.DataRecord{Sid: btc.ID, TimeMS: endMS - stepMS, EndMS: endMS, Closed: true, Values: map[string]any{"rate": rate}}
	}
	rig.mgr.FundingRepo = &stubBizFundingRepo{rows: map[int32][]*orm.DataRecord{btc.ID: {
		row(d0+stepMS+7, 0.01), row(d0+2*stepMS+3, 0.01), // before the first order exists
		row(d1+11, 0.01),           // 11 ms after the boundary the first entry is decided on: before its fill
		row(d1+stepMS+5, 0.0001),   // held by the first order
		row(d1+2*stepMS+2, 0.0002), // held by the first order
		row(d2+9, 0.0004),          // 9 ms after the boundary: still the first order, not the second
		row(d2+stepMS+1, 0.0008),   // held by the second order
		row(d2+2*stepMS+4, 0.0016), // held by the second order
		row(d3+6, 0.0032),          // held by the second order (its exit fills seconds later)
		row(d3+stepMS, 0.01),       // after everything is closed
	}}}
	bar := func(ms int64) {
		t.Helper()
		if err := rig.bar(btc, "1d", ms, dayMS, 100, 100, 100, 100); err != nil {
			t.Fatal(err)
		}
	}
	enter := func() *ormo.InOutOrder {
		t.Helper()
		od, err := rig.mgr.EnterOrder(btc, "1d", &strat.EnterReq{Tag: "fund", StratName: "rig", Amount: 10})
		if err != nil || od == nil {
			t.Fatalf("enter: od=%v err=%v", od, err)
		}
		return od
	}
	exit := func(od *ormo.InOutOrder) {
		t.Helper()
		if _, err := rig.mgr.ExitOrder(od, &strat.ExitReq{Tag: "done", StratName: "rig"}); err != nil {
			t.Fatal(err)
		}
	}
	paid := func(name string, od *ormo.InOutOrder, want float64) {
		t.Helper()
		if od.Status != ormo.InOutStatusFullExit {
			t.Fatalf("%s: order not closed, status=%d", name, od.Status)
		}
		ledger := od.Ledger()
		if ledger == nil || math.Abs(-ledger.Funding-want) > 1e-9 || math.Abs(od.GetInfoFloat64("funding")-want) > 1e-9 {
			t.Fatalf("%s: funding paid ledger=%+v info=%v, want %v", name, ledger, od.GetInfoFloat64("funding"), want)
		}
	}

	bar(d0)          // closes at d1, nothing is held
	first := enter() // decided at d1, filled 15 s into the next bar
	bar(d1)
	if first.Enter.Filled != 10 || first.Enter.UpdateAt <= d1+11 || first.Enter.UpdateAt >= d1+stepMS {
		t.Fatalf("first entry filled=%v at %d, want 10 shortly after %d", first.Enter.Filled, first.Enter.UpdateAt, d1)
	}
	exit(first)       // decided at d2
	second := enter() // decided at d2 as well
	bar(d2)
	// notional 1000 at the mark of 100: 0.0001 + 0.0002 + 0.0004
	paid("first", first, 0.7)
	exit(second) // decided at d3
	bar(d3)
	// 0.0008 + 0.0016 + 0.0032
	paid("second", second, 5.6)
	if got, want := rig.cash("USDT"), 10_000+first.Profit+second.Profit; math.Abs(got-want) > 1e-9 {
		t.Fatalf("cash=%v, want initial + order profits = %v", got, want)
	}
}
