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
	instruments := make(map[string]ledger.Instrument)
	changed := make(map[string]bool)
	for _, instrument := range plan.Instruments {
		// plan descriptors are decoded without a valuation context: risk is evaluated in the base currency
		instrument, err := snapshot.Valued(instrument)
		if err != nil {
			return err
		}
		instruments[instrument.ID] = instrument
		if len(plan.RebalancedInstruments) == 0 {
			changed[instrument.ID] = true
		}
	}
	for _, id := range plan.RebalancedInstruments {
		changed[id] = true
	}
	if len(instruments) == 0 {
		return errors.New("execution: risk-reserved plan lacks instrument units")
	}
	nav := make(map[ledger.StrategyID]dnum.Dec)
	for strategy, cash := range snapshot.StrategyCash() {
		nav[strategy] = cash
	}
	previousGross := make(map[ledger.StrategyID]dnum.Dec)
	desiredNet := make(map[string]int64)
	currentNet := make(map[string]int64)
	for _, lot := range snapshot.Lots {
		mark, ok := risk.Marks[lot.Instrument.ID]
		if !ok || !lot.Instrument.ValidMark(mark) {
			return errors.New("execution: risk reservation lacks current lot mark")
		}
		amount := lot.Instrument.RiskGross(lot.SignedSteps, mark)
		if changed[lot.Instrument.ID] {
			previousGross[lot.Strategy] = previousGross[lot.Strategy].Add(amount)
		}
		nav[lot.Strategy] = nav[lot.Strategy].Add(lot.EquityValue(mark))
		if !changed[lot.Instrument.ID] {
			instruments[lot.Instrument.ID] = lot.Instrument
		}
	}
	for _, position := range snapshot.ActualPositions {
		currentNet[position.Instrument.ID] = position.SignedSteps
		if _, ok := instruments[position.Instrument.ID]; !ok {
			instruments[position.Instrument.ID] = position.Instrument
		}
	}
	projectedLots, reservedPositions, projectionErr := ledger.ReservedCarriedExposure(snapshot, plan.CarriedTargets, plan.Instruments)
	if projectionErr != nil {
		return projectionErr
	}
	desiredGross := make(map[ledger.StrategyID]dnum.Dec)
	strategyCollateral := make(map[ledger.StrategyID]dnum.Dec)
	previousCollateral := make(map[ledger.StrategyID]dnum.Dec)
	for _, lot := range snapshot.Lots {
		previousCollateral[lot.Strategy] = previousCollateral[lot.Strategy].Add(lot.Instrument.Collateral(lot.SignedSteps, risk.Marks[lot.Instrument.ID], risk.MarginRate))
	}
	for _, lot := range projectedLots {
		if !changed[lot.Instrument.ID] {
			mark, ok := risk.Marks[lot.Instrument.ID]
			if !ok || !lot.Instrument.ValidMark(mark) {
				return errors.New("execution: projected lot mark missing")
			}
			desiredGross[lot.Strategy] = desiredGross[lot.Strategy].Add(lot.RiskGross(mark))
			previousGross[lot.Strategy] = previousGross[lot.Strategy].Add(lot.RiskGross(mark))
			strategyCollateral[lot.Strategy] = strategyCollateral[lot.Strategy].Add(lot.Collateral(mark, risk.MarginRate))
			instruments[lot.Instrument.ID] = lot.Instrument
		}
	}
	for _, target := range plan.Targets {
		// Untouched declarations preserve membership, while their actual pending
		// exposure above reserves the budget without initiating the old target.
		if !changed[target.Instrument] {
			continue
		}
		instrument, ok := instruments[target.Instrument]
		if !ok {
			return errors.New("execution: target instrument missing from risk reservation")
		}
		mark, ok := risk.Marks[target.Instrument]
		if !ok || !instrument.ValidMark(mark) {
			return errors.New("execution: target mark missing from risk reservation")
		}
		var err error
		desiredNet[target.Instrument], err = ledger.CheckedSteps(desiredNet[target.Instrument], target.SignedSteps)
		if err != nil {
			return err
		}
		desiredGross[target.Strategy] = desiredGross[target.Strategy].Add(instrument.RiskGross(target.SignedSteps, mark))
		strategyCollateral[target.Strategy] = strategyCollateral[target.Strategy].Add(instrument.Collateral(target.SignedSteps, mark, risk.MarginRate))
	}
	for _, order := range snapshot.Orders {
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
		currentNet[order.Intent.Instrument.ID], err = ledger.CheckedSteps(currentNet[order.Intent.Instrument.ID], remaining)
		if err != nil {
			return err
		}
	}
	for id, n := range currentNet {
		if !changed[id] {
			desiredNet[id] = n
		}
	}
	reservedMargin := make(map[string]dnum.Dec)
	for _, position := range reservedPositions {
		if !changed[position.Instrument.ID] {
			reservedMargin[position.Instrument.ID] = position.Collateral(risk.Marks[position.Instrument.ID], risk.MarginRate)
			desiredNet[position.Instrument.ID] = position.SignedSteps
			currentNet[position.Instrument.ID] = position.SignedSteps
		}
	}
	desiredMargin, currentMargin, totalGross, previousTotal := dnum.Zero, dnum.Zero, dnum.Zero, dnum.Zero
	for id, instrument := range instruments {
		mark, ok := risk.Marks[id]
		if !ok || !instrument.ValidMark(mark) {
			return errors.New("execution: account margin mark missing")
		}
		if amount, ok := reservedMargin[id]; ok {
			desiredMargin = desiredMargin.Add(amount)
			currentMargin = currentMargin.Add(amount)
		} else {
			desiredMargin = desiredMargin.Add(instrument.Collateral(desiredNet[id], mark, risk.MarginRate))
			currentMargin = currentMargin.Add(instrument.Collateral(currentNet[id], mark, risk.MarginRate))
		}
	}
	for strategy, amount := range desiredGross {
		limit, ok := risk.StrategyGrossLimits[strategy]
		if !ok || !limit.IsPositive() {
			return errors.New("execution: strategy reservation gross limit missing")
		}
		if amount.GreaterThan(previousGross[strategy]) && amount.GreaterThan(limit) || strategyCollateral[strategy].GreaterThan(previousCollateral[strategy]) && strategyCollateral[strategy].GreaterThan(nav[strategy]) {
			return errors.New("execution: strategy NAV/gross reservation no longer valid")
		}
		totalGross = totalGross.Add(amount)
		previousTotal = previousTotal.Add(previousGross[strategy])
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
