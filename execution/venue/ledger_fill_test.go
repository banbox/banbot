package venue

import (
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


// planFill is pure: it needs no Store, only the order and a lot loader.
func TestPlanFillSplitsCostFeeAndLotsWithoutStore(t *testing.T) {
	inst := ledgerInstrument()
	order := ledger.StoredOrder{AllocationFilled: map[string]int64{"x": 0, "y": 0}, Intent: ledger.OrderIntent{Instrument: inst, Side: ledger.Buy, Steps: 10, Allocations: []ledger.FillAllocation{
		{ID: "x", Strategy: "a", Lot: "la", Side: ledger.Buy, Kind: ledger.EntryIntent, Steps: 6},
		{ID: "y", Strategy: "b", Lot: "lb", Side: ledger.Buy, Kind: ledger.EntryIntent, Steps: 4},
	}}}
	loads := 0
	cost, fee := intentPrice("1000"), intentPrice("0.07")
	plan, err := ledger.PlanFill(ledger.FillInput{Order: order, Steps: 10, Cost: cost, Accrued: dnum.Zero, Fee: fee,
		LoadLot: func(s ledger.StrategyID, l ledger.VirtualLotID) (ledger.VirtualLot, error) {
			loads++
			return ledger.VirtualLot{Strategy: s, ID: l, Instrument: inst}, nil
		}})
	if err != nil || len(plan.Shares) != 2 || loads != 2 {
		t.Fatal(plan, err, loads)
	}
	basis, fees := dnum.Zero, dnum.Zero
	for _, sh := range plan.Shares {
		if sh.Lot.SignedSteps != sh.Units || sh.Delta != sh.Units {
			t.Fatalf("lot steps %+v", sh)
		}
		basis, fees = basis.Add(sh.Lot.CostBasis), fees.Add(sh.Fee)
	}
	if !basis.Equal(cost) {
		t.Fatalf("cost shares must add up to the fill cost: %s", basis)
	}
	if !fees.Add(plan.Residual).Equal(fee) {
		t.Fatalf("fee shares and residual must add up to the fee: %s + %s", fees, plan.Residual)
	}
	if plan.Shares[0].Allocation.ID != "x" || plan.Shares[1].Allocation.ID != "y" {
		t.Fatal("shares must follow allocation id order")
	}
}


func TestPlanFillEntriesAreTheCommitOrder(t *testing.T) {
	inst := ledgerInstrument()
	order := ledger.StoredOrder{Intent: ledger.OrderIntent{Instrument: inst, Side: ledger.Buy, Steps: 10, Allocations: []ledger.FillAllocation{
		{ID: "x", Strategy: "a", Lot: "la", Side: ledger.Buy, Kind: ledger.EntryIntent, Steps: 6},
		{ID: "y", Strategy: "b", Lot: "lb", Side: ledger.Buy, Kind: ledger.EntryIntent, Steps: 4}}}}
	plan, err := ledger.PlanFill(ledger.FillInput{Order: order, Report: ledger.FillReport{EventID: "e1", AtMS: 9}, Steps: 10, Cost: intentPrice("1000"), Accrued: dnum.Zero, Fee: intentPrice("0.07"),
		LoadLot: func(s ledger.StrategyID, l ledger.VirtualLotID) (ledger.VirtualLot, error) {
			return ledger.VirtualLot{Strategy: s, ID: l, Instrument: inst}, nil
		}})
	if err != nil || len(plan.Entries) != 2+boolInt(!plan.Residual.IsZero()) {
		t.Fatal(plan.Entries, err)
	}
	qty := int64(0)
	for _, e := range plan.Entries {
		if e.EventID != "e1" || e.AtMS != 9 {
			t.Fatal("every posting names the event and time", e)
		}
		qty += e.QuantityDelta
	}
	if qty != 10 || plan.Entries[0].Kind != "ExchangeFill" || plan.Entries[0].Strategy != "a" {
		t.Fatal(plan.Entries)
	}
	if last := plan.Entries[len(plan.Entries)-1]; !plan.Residual.IsZero() && (last.Kind != "FeeResidual" || !last.Fee.Equal(plan.Residual)) {
		t.Fatal("the fee residual posts last", last)
	}
}


func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}


func TestDeriveFillIncrementTable(t *testing.T) {
	inst := ledgerInstrument()
	order := ledger.StoredOrder{FilledSteps: 4, ReportedFee: intentPrice("0.04"), ReportedCost: intentPrice("400"), Intent: ledger.OrderIntent{Instrument: inst, Steps: 10}}
	inc := ledger.FillReport{Steps: 2, Price: intentPrice("100"), Fee: intentPrice("0.02")}
	cum := func(steps int64, cost, fee string) ledger.FillReport {
		return ledger.FillReport{Steps: steps, Cumulative: true, Price: intentPrice("100"), Cost: intentPrice(cost), Fee: intentPrice(fee)}
	}
	cases := []struct {
		name    string
		report  ledger.FillReport
		oldMode string
		bad     string
		steps   int64
		feeOnly bool
	}{
		{"incremental", inc, "", "", 2, false},
		{"incremental off tick", ledger.FillReport{Steps: 2, Price: intentPrice("100.005")}, "", "tick", 0, false},
		{"mixed modes", cum(6, "600", "0.06"), "incremental", "mixed", 0, false},
		{"authoritative snapshot may follow incremental", ledger.FillReport{Steps: 6, Cumulative: true, AuthoritativeSnapshot: true, Price: intentPrice("100"), Cost: intentPrice("600"), Fee: intentPrice("0.06")}, "incremental", "", 2, false},
		{"incremental cost must match", ledger.FillReport{Steps: 2, Price: intentPrice("100"), Cost: intentPrice("199")}, "", "cost does not match", 0, false},
		{"cumulative increment", cum(6, "600", "0.06"), "cumulative", "", 2, false},
		{"cumulative regress", cum(3, "300", "0.03"), "cumulative", "regressed", 0, false},
		{"cumulative fee correction", cum(4, "400", "0.05"), "cumulative", "", 0, true},
		{"cumulative cost without quantity", cum(4, "401", "0.04"), "cumulative", "without quantity", 0, false},
		{"overfill", cum(11, "1100", "0.1"), "cumulative", "exceeds", 0, false},
	}
	for _, c := range cases {
		got, err := store.DeriveFillIncrement(order, c.report, c.oldMode)
		if c.bad != "" {
			if err == nil || !contains(err.Error(), c.bad) {
				t.Errorf("%s: %v", c.name, err)
			}
			continue
		}
		if err != nil || got.Steps != c.steps || got.FeeOnly != c.feeOnly {
			t.Errorf("%s: %+v %v", c.name, got, err)
		}
	}
	got, _ := store.DeriveFillIncrement(order, cum(6, "600", "0.06"), "cumulative")
	if !got.Cost.Equal(intentPrice("200")) || !got.Fee.Equal(intentPrice("0.02")) || got.Mode != "cumulative" {
		t.Fatal("a cumulative report adds the difference to the highwater", got)
	}
}


func TestPlanAccountFillOneSidedAndHedged(t *testing.T) {
	inst := ledgerInstrument()
	flat := ledger.VirtualLot{Instrument: inst}
	in := ledger.AccountFillInput{Instrument: inst, Side: ledger.Buy, EventID: "e", AtMS: 5, Steps: 10, Cost: intentPrice("1000"), Accrued: dnum.Zero, Fee: intentPrice("1"), Actual: flat, Allocated: dnum.Zero}
	out, err := ledger.PlanAccountFill(in)
	if err != nil || out.Actual.SignedSteps != 10 || !out.Cash.Equal(intentPrice("-1")) || out.Entry.Kind != "RealAccountFill" || out.Entry.QuantityDelta != 10 || !out.Reclassify.IsZero() {
		t.Fatal(out, err)
	}
	// closing at a profit realizes on the account; strategies' own profit differs, so the bridge moves
	long := out.Actual
	sell := ledger.AccountFillInput{Instrument: inst, Side: ledger.Sell, EventID: "f", AtMS: 6, Steps: 10, Cost: intentPrice("1100"), Accrued: dnum.Zero, Fee: intentPrice("1"), Actual: long, Allocated: intentPrice("90")}
	closed, err := ledger.PlanAccountFill(sell)
	if err != nil || closed.Actual.SignedSteps != 0 || !closed.Realized.Equal(intentPrice("100")) || !closed.Reclassify.Equal(intentPrice("-10")) || closed.Entry.QuantityDelta != -10 {
		t.Fatal(closed, err)
	}
	hedged := ledger.AccountFillInput{Instrument: inst, Side: ledger.Buy, EventID: "h", AtMS: 7, Steps: 3, Cost: intentPrice("300"), Fee: intentPrice("0.5"), Actual: flat, Hedged: true,
		Booked: ledger.TradeResult{Realized: intentPrice("7"), Cash: intentPrice("6.5")}, Allocated: intentPrice("7")}
	h, err := ledger.PlanAccountFill(hedged)
	if err != nil || !h.Realized.Equal(intentPrice("7")) || !h.Cash.Equal(intentPrice("6.5")) || !h.Actual.Fees.Equal(intentPrice("0.5")) || h.Actual.SignedSteps != 0 || !h.Reclassify.IsZero() {
		t.Fatal("a hedged account fill takes the Book's result and leaves the position to the Book restatement", h, err)
	}
}
