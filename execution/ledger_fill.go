package execution

import (
	"sort"

	"github.com/banbox/banbot/execution/dnum"
)

// ApplyFill is validate -> plan -> commit. Validation (ApplyFill) checks the report against the stored order;
// planFill is a pure function of its inputs that splits one venue fill over the frozen allocations and
// computes every lot, cash and posting effect; the commit step writes the plan, the account position and the
// Book in the one transaction. planFill touches no storage, so allocation, rounding and realization rules
// are testable without a Store.

// fillInput is everything planFill reads. LoadLot supplies the stored lot of an allocation that takes part (a
// zero lot for an unknown one); it is called once per distinct lot, in allocation id order.
type fillInput struct {
	Order   StoredOrder
	Report  FillReport
	Steps   int64
	Cost    dnum.Dec
	Accrued dnum.Dec
	Fee     dnum.Dec
	LoadLot func(StrategyID, VirtualLotID) (VirtualLot, error)
}

type lotKey struct {
	Strategy StrategyID
	Lot      VirtualLotID
}

// fillShare is the effect of a fill on one frozen allocation.
type fillShare struct {
	Allocation  FillAllocation
	Units       int64
	Lot         VirtualLot // the lot after the fill
	Cost        dnum.Dec
	Fee         dnum.Dec
	Realized    dnum.Dec
	Cash        dnum.Dec // strategy cash effect
	PostingCash dnum.Dec // cash of the ledger posting
	Delta       int64    // signed steps of the posting
}

type fillPlan struct {
	Shares   []fillShare
	Realized dnum.Dec // sum over the shares
	Fee      dnum.Dec // fee allocated to shares
	Residual dnum.Dec // fee left to the unassigned account
}

// fillDemands lists the open steps of every allocation of the order.
func fillDemands(order StoredOrder) (map[string]int64, map[string]FillAllocation) {
	demands := make(map[string]int64)
	allocations := make(map[string]FillAllocation)
	for _, a := range order.Intent.Allocations {
		if filled := order.AllocationFilled[a.ID]; a.Steps > filled {
			demands[a.ID] = a.Steps - filled
			allocations[a.ID] = a
		}
	}
	return demands, allocations
}

func planFill(in fillInput) (fillPlan, error) {
	var plan fillPlan
	inst := in.Order.Intent.Instrument
	demands, allocations := fillDemands(in.Order)
	assigned, err := AllocateSteps(in.Steps, demands)
	if err != nil {
		return plan, err
	}
	keys := make([]string, 0, len(assigned))
	for id := range assigned {
		keys = append(keys, id)
	}
	sort.Strings(keys)
	plan.Realized, plan.Fee = dnum.Zero, dnum.Zero
	costShares := make(map[string]dnum.Dec, len(keys))
	accruedShares := make(map[string]dnum.Dec, len(keys))
	costResidual, accruedResidual := in.Cost, in.Accrued
	moneyUnit := dnum.New(1, -inst.MoneyScale)
	last := ""
	for _, id := range keys {
		if assigned[id] > 0 {
			last = id
			part, _ := in.Cost.Mul(dnum.NewFromInt(assigned[id])).QuoRem(dnum.NewFromInt(in.Steps), inst.MoneyScale)
			costShares[id] = part
			costResidual = costResidual.Sub(part)
			apart, _ := in.Accrued.Mul(dnum.NewFromInt(assigned[id])).QuoRem(dnum.NewFromInt(in.Steps), inst.MoneyScale)
			accruedShares[id] = apart
			accruedResidual = accruedResidual.Sub(apart)
		}
	}
	lots := make(map[lotKey]VirtualLot)
	for _, id := range keys {
		units := assigned[id]
		if units == 0 {
			continue
		}
		a := allocations[id]
		partFee, _ := in.Fee.Mul(dnum.NewFromInt(units)).QuoRem(dnum.NewFromInt(in.Steps), inst.MoneyScale)
		k := lotKey{a.Strategy, a.Lot}
		lot, ok := lots[k]
		if !ok {
			if lot, err = in.LoadLot(a.Strategy, a.Lot); err != nil {
				return plan, err
			}
		}
		// Whole money units follow stable IDs; the last positive allocation
		// retains any exact subunit residual without rounding cost upward.
		partCost := costShares[id]
		if costResidual.GreaterThanOrEqual(moneyUnit) {
			partCost = partCost.Add(moneyUnit)
			costResidual = costResidual.Sub(moneyUnit)
		}
		if id == last {
			partCost = partCost.Add(costResidual)
		}
		partAccrued := accruedShares[id]
		if id == last {
			partAccrued = partAccrued.Add(accruedResidual)
		}
		oldSteps := lot.SignedSteps
		realized, err := updateLot(&lot, a.Side, a.Kind, units, partCost, partFee)
		if err != nil {
			return plan, err
		}
		accruedCash, _ := lotAccrued(&lot, a.Side, oldSteps, units, partAccrued, inst.MoneyScale)
		lots[k] = lot
		delta := units
		if a.Side == Sell {
			delta = -units
		}
		cash := tradeCash(lot.Instrument, a.Side, partCost, realized, partFee).Add(accruedCash)
		postingCash := partFee.Neg()
		if lot.Instrument.IsCashSettled() {
			postingCash = cash
		}
		plan.Shares = append(plan.Shares, fillShare{Allocation: a, Units: units, Lot: lot, Cost: partCost, Fee: partFee, Realized: realized, Cash: cash, PostingCash: postingCash, Delta: delta})
		plan.Realized = plan.Realized.Add(realized)
		plan.Fee = plan.Fee.Add(partFee)
	}
	plan.Residual = in.Fee.Sub(plan.Fee)
	return plan, nil
}
