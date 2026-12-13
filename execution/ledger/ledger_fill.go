package ledger

import (
	"sort"

	"github.com/banbox/banbot/execution/dnum"
)


// ApplyFill is validate -> apply -> commit. Validation (ApplyFill) checks the report against the stored order.
// The apply step is pure: planFill splits one venue fill over the frozen allocations and computes every lot,
// cash and posting effect of the strategies (fillPlan.Entries), then, after the Book has booked the fill,
// planAccountFill computes the real account position and its posting from the Book's result. The commit
// steps (Store.commitFillPlan, Store.commitAccountFill) only write what the plans say, in the one transaction.
// Neither plan function touches storage, so allocation, rounding, realization and posting rules are testable
// without a Store.

// fillInput is everything planFill reads. LoadLot supplies the stored lot of an allocation that takes part (a
// zero lot for an unknown one); it is called once per distinct lot, in allocation id order.
type FillInput struct {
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


type FillPlan struct {
	Shares   []fillShare
	Realized dnum.Dec // sum over the shares
	Fee      dnum.Dec // fee allocated to shares
	Residual dnum.Dec // fee left to the unassigned account
	// Entries are the postings of the plan in commit order: one ExchangeFill per share, then the FeeResidual.
	Entries []LedgerEntry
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


func PlanFill(in FillInput) (FillPlan, error) {
	var plan FillPlan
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
		realized, err := UpdateLot(&lot, a.Side, a.Kind, units, partCost, partFee)
		if err != nil {
			return plan, err
		}
		accruedCash, _ := lotAccrued(&lot, a.Side, oldSteps, units, partAccrued, inst.MoneyScale)
		lots[k] = lot
		delta := units
		if a.Side == Sell {
			delta = -units
		}
		cash := TradeCash(lot.Instrument, a.Side, partCost, realized, partFee).Add(accruedCash)
		postingCash := partFee.Neg()
		if lot.Instrument.IsCashSettled() {
			postingCash = cash
		}
		plan.Shares = append(plan.Shares, fillShare{Allocation: a, Units: units, Lot: lot, Cost: partCost, Fee: partFee, Realized: realized, Cash: cash, PostingCash: postingCash, Delta: delta})
		plan.Realized = plan.Realized.Add(realized)
		plan.Fee = plan.Fee.Add(partFee)
	}
	plan.Residual = in.Fee.Sub(plan.Fee)
	for _, sh := range plan.Shares {
		a := sh.Allocation
		plan.Entries = append(plan.Entries, LedgerEntry{EventID: in.Report.EventID, Kind: "ExchangeFill", Strategy: a.Strategy, Lot: a.Lot, QuantityDelta: sh.Delta, CashDelta: sh.PostingCash, RealizedPnL: sh.Realized, Fee: sh.Fee, AtMS: in.Report.AtMS})
	}
	if !plan.Residual.IsZero() {
		plan.Entries = append(plan.Entries, LedgerEntry{EventID: in.Report.EventID, Kind: "FeeResidual", CashDelta: plan.Residual.Neg(), Fee: plan.Residual, AtMS: in.Report.AtMS})
	}
	return plan, nil
}


// accountFillInput is everything planAccountFill reads: the order, the fill, the real account position before
// it and, for a two-sided instrument, the Book's result of the same fill.
type AccountFillInput struct {
	Instrument Instrument
	Side       OrderSide
	EventID    string
	AtMS       int64
	Steps      int64
	Cost       dnum.Dec
	Accrued    dnum.Dec
	Fee        dnum.Dec
	Actual     VirtualLot
	Hedged     bool
	Booked     TradeResult
	// Allocated is the realized profit the strategy lots took (fillPlan.Realized).
	Allocated dnum.Dec
}


// accountFill is the effect of a fill on the real account position: the position after it, the cash it moved,
// the reclassification between the strategies' synthetic profit and the account's, and its posting.
type AccountFill struct {
	Actual     VirtualLot
	Realized   dnum.Dec
	Cash       dnum.Dec
	Reclassify dnum.Dec
	Entry      LedgerEntry
}


// planAccountFill is the pure account half of the fill step. A two-sided account position is what the Book
// booked by the fill's open/close flag (opening the opposite side realises nothing); any other is the one-sided
// lot the fill updates.
func PlanAccountFill(in AccountFillInput) (AccountFill, error) {
	out := AccountFill{Actual: in.Actual}
	if in.Hedged {
		out.Realized, out.Cash = in.Booked.Realized, in.Booked.Cash
		out.Actual.RealizedPnL, out.Actual.Fees = out.Actual.RealizedPnL.Add(in.Booked.Realized), out.Actual.Fees.Add(in.Fee)
	} else {
		old := out.Actual.SignedSteps
		realized, err := UpdateLot(&out.Actual, in.Side, EntryIntent, in.Steps, in.Cost, in.Fee)
		if err != nil {
			return out, err
		}
		accruedCash, _ := lotAccrued(&out.Actual, in.Side, old, in.Steps, in.Accrued, in.Instrument.MoneyScale)
		out.Realized = realized
		out.Cash = TradeCash(out.Actual.Instrument, in.Side, in.Cost, realized, in.Fee).Add(accruedCash)
	}
	out.Reclassify = in.Allocated.Sub(out.Realized)
	if in.Instrument.IsCashSettled() {
		out.Reclassify = dnum.Zero
	}
	delta := in.Steps
	if in.Side == Sell {
		delta = -in.Steps
	}
	out.Entry = LedgerEntry{EventID: in.EventID, Kind: "RealAccountFill", QuantityDelta: delta, CashDelta: out.Cash, RealizedPnL: out.Realized, Fee: in.Fee, AtMS: in.AtMS}
	return out, nil
}


// lotAccrued books the accrued interest of a fill part on a lot's one-sided position (the Book's
// Trade accrued handling): the part of the fill that closes the lot's old quantity releases that share of the
// interest carried with it and pays or receives the fill's interest for that part; the part that opens or
// adds carries its interest. It returns the cash of the interest (negative for a buy, positive for a sell)
// and the interest income it realises.
func lotAccrued(lot *VirtualLot, side OrderSide, oldSteps, units int64, accrued dnum.Dec, scale int32) (cash, income dnum.Dec) {
	closing := int64(0)
	if oldSteps > 0 && side == Sell || oldSteps < 0 && side == Buy {
		closing = min(AbsSteps(oldSteps), units)
	}
	closeAccrued := PartOf(accrued, closing, units, scale)
	openAccrued := accrued.Sub(closeAccrued)
	if closing > 0 {
		release := PartOf(lot.Accrued, closing, AbsSteps(oldSteps), scale)
		lot.Accrued = lot.Accrued.Sub(release)
		if side == Sell {
			income = closeAccrued.Sub(release)
		} else {
			income = release.Sub(closeAccrued)
		}
		lot.Income = lot.Income.Add(income)
	}
	if openAccrued.IsPositive() {
		lot.Accrued = lot.Accrued.Add(openAccrued)
	}
	if lot.SignedSteps == 0 {
		lot.Accrued = dnum.Zero
	}
	if side == Buy {
		return accrued.Neg(), income
	}
	return accrued, income
}
