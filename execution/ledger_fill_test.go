package execution

import (
	"testing"

	"github.com/banbox/banbot/execution/dnum"
)

// planFill is pure: it needs no Store, only the order and a lot loader.
func TestPlanFillSplitsCostFeeAndLotsWithoutStore(t *testing.T) {
	inst := ledgerInstrument()
	order := StoredOrder{AllocationFilled: map[string]int64{"x": 0, "y": 0}, Intent: OrderIntent{Instrument: inst, Side: Buy, Steps: 10, Allocations: []FillAllocation{
		{ID: "x", Strategy: "a", Lot: "la", Side: Buy, Kind: EntryIntent, Steps: 6},
		{ID: "y", Strategy: "b", Lot: "lb", Side: Buy, Kind: EntryIntent, Steps: 4},
	}}}
	loads := 0
	cost, fee := intentPrice("1000"), intentPrice("0.07")
	plan, err := planFill(fillInput{Order: order, Steps: 10, Cost: cost, Accrued: dnum.Zero, Fee: fee,
		LoadLot: func(s StrategyID, l VirtualLotID) (VirtualLot, error) {
			loads++
			return VirtualLot{Strategy: s, ID: l, Instrument: inst}, nil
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
