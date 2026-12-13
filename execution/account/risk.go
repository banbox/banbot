package account

import (
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// A coordinated plan reserves its complete account budget against bounded
// frozen marks. Every first send rechecks that reservation against current
// settled equity and strategy NAV, so fees/transfers cannot silently reuse an
// obsolete allowance. Expired marks require a new combined plan.
func ValidatePlanReservation(snapshot ledger.AccountSnapshot, plan ledger.Plan, risk ledger.PortfolioRisk, nowMS int64) error {
	if snapshot.RiskFrozen || plan.RiskValidUntilMS <= nowMS {
		return errors.New("execution: frozen risk reservation expired or account frozen")
	}
	in := &reservationInput{snapshot: snapshot, plan: plan, risk: risk}
	r := reservationCheck{
		instruments:        make(map[string]ledger.Instrument),
		changed:            make(map[string]bool),
		nav:                make(map[ledger.StrategyID]dnum.Dec),
		previousGross:      make(map[ledger.StrategyID]dnum.Dec),
		desiredNet:         make(map[string]int64),
		currentNet:         make(map[string]int64),
		desiredGross:       make(map[ledger.StrategyID]dnum.Dec),
		strategyCollateral: make(map[ledger.StrategyID]dnum.Dec),
		previousCollateral: make(map[ledger.StrategyID]dnum.Dec),
	}
	if err := r.collectInstruments(in); err != nil {
		return err
	}
	if err := r.scanLots(in); err != nil {
		return err
	}
	projectedLots, reservedPositions, projectionErr := ledger.ReservedCarriedExposure(snapshot, plan.CarriedTargets, plan.Instruments)
	if projectionErr != nil {
		return projectionErr
	}
	if err := r.addProjectedLots(in, projectedLots); err != nil {
		return err
	}
	if err := r.addPlanTargets(in); err != nil {
		return err
	}
	if err := r.reserveWorkingOrders(in); err != nil {
		return err
	}
	reservedMargin := make(map[string]dnum.Dec)
	r.settleUnchangedNet(in, reservedPositions, reservedMargin)
	desiredMargin, currentMargin, err := r.margins(in, reservedMargin)
	if err != nil {
		return err
	}
	totalGross, previousTotal, err := r.grossLimits(in)
	if err != nil {
		return err
	}
	equity, err := snapshot.Equity(risk.Marks)
	if err != nil {
		return err
	}
	if desiredMargin.GreaterThan(currentMargin) && (desiredMargin.GreaterThan(risk.MaxAccountMargin) || desiredMargin.GreaterThan(equity)) || totalGross.GreaterThan(previousTotal) && totalGross.GreaterThan(risk.MaxVirtualGross) {
		return errors.New("execution: account equity/margin reservation no longer valid")
	}
	return nil
}

// reservationInput is the read-only input of a reservation check. It is kept apart from the working maps so
// the escape analysis (which tracks a struct's pointers as one) keeps the maps on the stack.
type reservationInput struct {
	snapshot ledger.AccountSnapshot
	plan     ledger.Plan
	risk     ledger.PortfolioRisk
}

// reservationCheck is the working state of one ValidatePlanReservation: the exposure the plan would reach
// versus the exposure the account holds now, per strategy and per instrument.
type reservationCheck struct {
	instruments        map[string]ledger.Instrument
	changed            map[string]bool
	nav                map[ledger.StrategyID]dnum.Dec
	previousGross      map[ledger.StrategyID]dnum.Dec
	desiredNet         map[string]int64
	currentNet         map[string]int64
	desiredGross       map[ledger.StrategyID]dnum.Dec
	strategyCollateral map[ledger.StrategyID]dnum.Dec
	previousCollateral map[ledger.StrategyID]dnum.Dec
}

// collectInstruments values the plan's instrument descriptors and marks the instruments the plan rebalances.
func (r *reservationCheck) collectInstruments(in *reservationInput) error {
	for _, instrument := range in.plan.Instruments {
		// plan descriptors are decoded without a valuation context: risk is evaluated in the base currency
		instrument, err := in.snapshot.Valued(instrument)
		if err != nil {
			return err
		}
		r.instruments[instrument.ID] = instrument
		if len(in.plan.RebalancedInstruments) == 0 {
			r.changed[instrument.ID] = true
		}
	}
	for _, id := range in.plan.RebalancedInstruments {
		r.changed[id] = true
	}
	if len(r.instruments) == 0 {
		return errors.New("execution: risk-reserved plan lacks instrument units")
	}
	return nil
}

// scanLots accumulates per-strategy NAV, previous gross and collateral from the held lots and the actual
// positions' current net.
func (r *reservationCheck) scanLots(in *reservationInput) error {
	for strategy, cash := range in.snapshot.StrategyCash() {
		r.nav[strategy] = cash
	}
	for _, lot := range in.snapshot.Lots {
		mark, ok := in.risk.Marks[lot.Instrument.ID]
		if !ok || !lot.Instrument.ValidMark(mark) {
			return errors.New("execution: risk reservation lacks current lot mark")
		}
		amount := lot.Instrument.RiskGross(lot.SignedSteps, mark)
		if r.changed[lot.Instrument.ID] {
			r.previousGross[lot.Strategy] = r.previousGross[lot.Strategy].Add(amount)
		}
		r.nav[lot.Strategy] = r.nav[lot.Strategy].Add(lot.EquityValue(mark))
		if !r.changed[lot.Instrument.ID] {
			r.instruments[lot.Instrument.ID] = lot.Instrument
		}
	}
	for _, position := range in.snapshot.ActualPositions {
		r.currentNet[position.Instrument.ID] = position.SignedSteps
		if _, ok := r.instruments[position.Instrument.ID]; !ok {
			r.instruments[position.Instrument.ID] = position.Instrument
		}
	}
	return nil
}

// addProjectedLots adds the carried exposure of instruments the plan leaves untouched to both sides.
func (r *reservationCheck) addProjectedLots(in *reservationInput, projectedLots []ledger.ExposureReservation) error {
	for _, lot := range in.snapshot.Lots {
		r.previousCollateral[lot.Strategy] = r.previousCollateral[lot.Strategy].Add(lot.Instrument.Collateral(lot.SignedSteps, in.risk.Marks[lot.Instrument.ID], in.risk.MarginRate))
	}
	for _, lot := range projectedLots {
		if !r.changed[lot.Instrument.ID] {
			mark, ok := in.risk.Marks[lot.Instrument.ID]
			if !ok || !lot.Instrument.ValidMark(mark) {
				return errors.New("execution: projected lot mark missing")
			}
			r.desiredGross[lot.Strategy] = r.desiredGross[lot.Strategy].Add(lot.RiskGross(mark))
			r.previousGross[lot.Strategy] = r.previousGross[lot.Strategy].Add(lot.RiskGross(mark))
			r.strategyCollateral[lot.Strategy] = r.strategyCollateral[lot.Strategy].Add(lot.Collateral(mark, in.risk.MarginRate))
			r.instruments[lot.Instrument.ID] = lot.Instrument
		}
	}
	return nil
}

// addPlanTargets adds the desired exposure of the plan's executable targets of the rebalanced instruments.
func (r *reservationCheck) addPlanTargets(in *reservationInput) error {
	for _, target := range in.plan.Targets {
		// Untouched declarations preserve membership, while their actual pending
		// exposure above reserves the budget without initiating the old target.
		if !r.changed[target.Instrument] {
			continue
		}
		instrument, ok := r.instruments[target.Instrument]
		if !ok {
			return errors.New("execution: target instrument missing from risk reservation")
		}
		mark, ok := in.risk.Marks[target.Instrument]
		if !ok || !instrument.ValidMark(mark) {
			return errors.New("execution: target mark missing from risk reservation")
		}
		var err error
		r.desiredNet[target.Instrument], err = ledger.CheckedSteps(r.desiredNet[target.Instrument], target.SignedSteps)
		if err != nil {
			return err
		}
		r.desiredGross[target.Strategy] = r.desiredGross[target.Strategy].Add(instrument.RiskGross(target.SignedSteps, mark))
		r.strategyCollateral[target.Strategy] = r.strategyCollateral[target.Strategy].Add(instrument.Collateral(target.SignedSteps, mark, in.risk.MarginRate))
	}
	return nil
}

// reserveWorkingOrders adds the remaining quantity of every working order to the current net and refuses an
// unresolved order.
func (r *reservationCheck) reserveWorkingOrders(in *reservationInput) error {
	for _, order := range in.snapshot.Orders {
		if order.State == ledger.OrderUnknown || order.State == ledger.OrderSending || order.State == ledger.OrderCancelPending {
			return errors.New("execution: unresolved order invalidates budget admission")
		}
		if order.State != ledger.OrderAcknowledged && order.State != ledger.OrderPartial {
			continue
		}
		// A dormant reduce-only reservation cannot release carried risk early.
		if order.Intent.Conditional != nil {
			continue
		}
		remaining := order.Intent.Steps - order.FilledSteps
		if order.Intent.Side == ledger.Sell {
			remaining = -remaining
		}
		var err error
		r.currentNet[order.Intent.Instrument.ID], err = ledger.CheckedSteps(r.currentNet[order.Intent.Instrument.ID], remaining)
		if err != nil {
			return err
		}
	}
	return nil
}

// settleUnchangedNet pins the desired net of untouched instruments to their current net, and of carried
// reserved positions to their reserved size; reservedMargin receives the margin those reserved positions hold.
func (r *reservationCheck) settleUnchangedNet(in *reservationInput, reservedPositions []ledger.ExposureReservation, reservedMargin map[string]dnum.Dec) {
	for id, n := range r.currentNet {
		if !r.changed[id] {
			r.desiredNet[id] = n
		}
	}
	for _, position := range reservedPositions {
		if !r.changed[position.Instrument.ID] {
			reservedMargin[position.Instrument.ID] = position.Collateral(in.risk.Marks[position.Instrument.ID], in.risk.MarginRate)
			r.desiredNet[position.Instrument.ID] = position.SignedSteps
			r.currentNet[position.Instrument.ID] = position.SignedSteps
		}
	}
}

// margins sums the collateral of the desired and the current net over all instruments.
func (r *reservationCheck) margins(in *reservationInput, reservedMargin map[string]dnum.Dec) (desiredMargin, currentMargin dnum.Dec, err error) {
	desiredMargin, currentMargin = dnum.Zero, dnum.Zero
	for id, instrument := range r.instruments {
		mark, ok := in.risk.Marks[id]
		if !ok || !instrument.ValidMark(mark) {
			return desiredMargin, currentMargin, errors.New("execution: account margin mark missing")
		}
		if amount, ok := reservedMargin[id]; ok {
			desiredMargin = desiredMargin.Add(amount)
			currentMargin = currentMargin.Add(amount)
		} else {
			desiredMargin = desiredMargin.Add(instrument.Collateral(r.desiredNet[id], mark, in.risk.MarginRate))
			currentMargin = currentMargin.Add(instrument.Collateral(r.currentNet[id], mark, in.risk.MarginRate))
		}
	}
	return desiredMargin, currentMargin, nil
}

// grossLimits checks every strategy's gross and collateral against its limit and NAV and returns the total
// desired and previous gross.
func (r *reservationCheck) grossLimits(in *reservationInput) (totalGross, previousTotal dnum.Dec, err error) {
	totalGross, previousTotal = dnum.Zero, dnum.Zero
	for strategy, amount := range r.desiredGross {
		limit, ok := in.risk.StrategyGrossLimits[strategy]
		if !ok || !limit.IsPositive() {
			return totalGross, previousTotal, errors.New("execution: strategy reservation gross limit missing")
		}
		if amount.GreaterThan(r.previousGross[strategy]) && amount.GreaterThan(limit) || r.strategyCollateral[strategy].GreaterThan(r.previousCollateral[strategy]) && r.strategyCollateral[strategy].GreaterThan(r.nav[strategy]) {
			return totalGross, previousTotal, errors.New("execution: strategy NAV/gross reservation no longer valid")
		}
		totalGross = totalGross.Add(amount)
		previousTotal = previousTotal.Add(r.previousGross[strategy])
	}
	return totalGross, previousTotal, nil
}
