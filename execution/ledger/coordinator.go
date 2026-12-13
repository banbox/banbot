package ledger

import (
	"errors"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
)

// ExecutableTarget is an absolute virtual position whose conditions have
// already been evaluated. Pending stop/limit intents are not targets; carry
// them unchanged in the account-combined Plan until they become executable.
type ExecutableTarget struct {
	Strategy    StrategyID
	Lot         VirtualLotID
	SignedSteps int64
	Instrument  string
	// SourceSequence identifies the contributor's accepted revision even when
	// another strategy owns the later account-combined replacement plan.
	SourceSequence uint64 `json:",omitempty"`
}

type PortfolioRisk struct {
	MarginRate          dnum.Dec
	MaxAccountMargin    dnum.Dec
	MaxVirtualGross     dnum.Dec
	StrategyGrossLimits map[StrategyID]dnum.Dec
	Marks               map[string]dnum.Dec
}

type VirtualDelta struct {
	Strategy      StrategyID
	Lot           VirtualLotID
	Side          OrderSide
	Steps         int64
	ReducingSteps int64
}

type ExecutionLeg struct {
	Side       OrderSide
	Steps      int64
	ReduceOnly bool
}

type Coordination struct {
	ActualSteps    int64
	ProjectedSteps int64
	DesiredSteps   int64
	VirtualGross   dnum.Dec
	AccountMargin  dnum.Dec
	Deltas         []VirtualDelta
	Legs           []ExecutionLeg // decrease precedes increase across a net reversal
}

// coordState carries the intermediate exposure maps between Coordinate stages.
type coordState struct {
	snapshot    AccountSnapshot
	instrument  Instrument
	observation ExecutionObservation
	risk        PortfolioRisk
	marks       map[string]dnum.Dec
	// projected lots include confirmed remaining real orders; original are the lots as stored.
	projected, original map[lotKey]int64
	strategyNAV         map[StrategyID]dnum.Dec
	projectedLots       []VirtualLot
	projectedPositions  []VirtualLot
	otherGross          map[StrategyID]dnum.Dec
	otherMargin         dnum.Dec
}

// Coordinate computes against actual net plus confirmed remaining real orders
// and separately against strategy lots plus their frozen allocations. Unknown,
// Sending and CancelPending block all ordinary deltas, including decreases.
// Stages: validate -> baselines -> other-instrument exposure -> open-order projection ->
// target deltas -> strategy/account budgets -> execution legs.
func Coordinate(snapshot AccountSnapshot, targets []ExecutableTarget, instrument Instrument, observation ExecutionObservation, risk PortfolioRisk) (Coordination, error) {
	var result Coordination
	instrument, err := validateCoordination(snapshot, instrument, observation, risk)
	if err != nil {
		return result, err
	}
	marks := make(map[string]dnum.Dec, len(risk.Marks)+1)
	for id, mark := range risk.Marks {
		marks[id] = mark
	}
	marks[instrument.ID] = observation.Price
	equity, err := snapshot.Equity(marks)
	if err != nil {
		return result, err
	}
	st := &coordState{snapshot: snapshot, instrument: instrument, observation: observation, risk: risk, marks: marks}
	if err := st.lotBaselines(); err != nil {
		return result, err
	}
	if err := st.otherExposure(); err != nil {
		return result, err
	}
	for _, position := range snapshot.ActualPositions {
		if position.Instrument.ID == instrument.ID {
			result.ActualSteps = position.SignedSteps
		}
	}
	result.ProjectedSteps = result.ActualSteps
	if err := st.projectOpenOrders(&result); err != nil {
		return result, err
	}
	budget, err := st.planTargets(targets, &result)
	if err != nil {
		return result, err
	}
	if err := st.checkStrategyBudgets(budget, &result); err != nil {
		return result, err
	}
	result.AccountMargin = instrument.Collateral(result.DesiredSteps, observation.Price, risk.MarginRate).Add(st.otherMargin)
	currentMargin := instrument.Collateral(result.ProjectedSteps, observation.Price, risk.MarginRate).Add(st.otherMargin)
	if result.AccountMargin.GreaterThan(currentMargin) && (result.AccountMargin.GreaterThan(risk.MaxAccountMargin) || result.AccountMargin.GreaterThan(equity)) {
		return result, Rejected(RejectRiskLimit, "execution: actual net margin allowance exceeded")
	}
	delta, err := CheckedSteps(result.DesiredSteps, -result.ProjectedSteps)
	if err != nil {
		return result, err
	}
	result.Legs = planExecutionLegs(result.ProjectedSteps, delta)
	sort.Slice(result.Deltas, func(a, b int) bool {
		if result.Deltas[a].Strategy != result.Deltas[b].Strategy {
			return result.Deltas[a].Strategy < result.Deltas[b].Strategy
		}
		return result.Deltas[a].Lot < result.Deltas[b].Lot
	})
	return result, nil
}

// validateCoordination checks the account/instrument/observation/risk inputs and returns the
// instrument valued in the account's base currency.
func validateCoordination(snapshot AccountSnapshot, instrument Instrument, observation ExecutionObservation, risk PortfolioRisk) (Instrument, error) {
	if err := instrument.Validate(); err != nil {
		return instrument, err
	}
	// risk amounts are in the account's base currency
	instrument, err := snapshot.Valued(instrument)
	if err != nil {
		return instrument, err
	}
	if snapshot.RiskFrozen {
		return instrument, errors.New("execution: external account state freezes coordination")
	}
	if err := instrument.CheckExecutionTime(observation.AtMS); err != nil {
		return instrument, err
	}
	if !observation.Price.IsPositive() || observation.AtMS < 0 || observation.ValidUntilMS <= observation.AtMS || !risk.MarginRate.IsPositive() || risk.MarginRate.GreaterThan(dnum.NewFromInt(1)) || !risk.MaxAccountMargin.IsPositive() || !risk.MaxVirtualGross.IsPositive() {
		return instrument, errors.New("execution: invalid coordination observation/risk limits")
	}
	return instrument, nil
}

// lotBaselines fills the per-lot steps of the coordinated instrument and the per-strategy NAV.
func (st *coordState) lotBaselines() error {
	st.projected = make(map[lotKey]int64)
	st.original = make(map[lotKey]int64)
	st.strategyNAV = make(map[StrategyID]dnum.Dec)
	for id, cash := range st.snapshot.StrategyCash() {
		st.strategyNAV[id] = cash
	}
	for _, lot := range st.snapshot.Lots {
		mark, ok := st.marks[lot.Instrument.ID]
		if !ok || !lot.Instrument.ValidMark(mark) {
			return errors.New("execution: strategy valuation mark missing")
		}
		st.strategyNAV[lot.Strategy] = st.strategyNAV[lot.Strategy].Add(lot.EquityValue(mark))
		if lot.Instrument.ID == st.instrument.ID {
			key := lotKey{lot.Strategy, lot.ID}
			st.projected[key] = lot.SignedSteps
			st.original[key] = lot.SignedSteps
		}
	}
	return nil
}

// otherExposure sums gross (per strategy) and margin of everything except the coordinated instrument.
func (st *coordState) otherExposure() error {
	var err error
	st.projectedLots, st.projectedPositions, err = ConfirmedExposure(st.snapshot)
	if err != nil {
		return err
	}
	st.otherGross = make(map[StrategyID]dnum.Dec)
	for _, lot := range st.projectedLots {
		if lot.Instrument.ID != st.instrument.ID {
			mark, ok := st.marks[lot.Instrument.ID]
			if !ok || !lot.Instrument.ValidMark(mark) {
				return errors.New("execution: projected lot mark missing")
			}
			st.otherGross[lot.Strategy] = st.otherGross[lot.Strategy].Add(lot.Instrument.RiskGross(lot.SignedSteps, mark))
		}
	}
	st.otherMargin = dnum.Zero
	for _, position := range st.projectedPositions {
		if position.Instrument.ID != st.instrument.ID {
			mark, ok := st.marks[position.Instrument.ID]
			if !ok || !position.Instrument.ValidMark(mark) {
				return errors.New("execution: projected position mark missing")
			}
			st.otherMargin = st.otherMargin.Add(position.Instrument.Collateral(position.SignedSteps, mark, st.risk.MarginRate))
		}
	}
	return nil
}

// projectOpenOrders adds confirmed remaining real orders to the projected net and lot steps.
func (st *coordState) projectOpenOrders(result *Coordination) error {
	var err error
	for _, order := range st.snapshot.Orders {
		if order.State == OrderSending || order.State == OrderUnknown || order.State == OrderCancelPending {
			return errors.New("execution: unresolved real order blocks ordinary deltas")
		}
		if order.State != OrderAcknowledged && order.State != OrderPartial {
			continue
		}
		if order.Intent.Conditional != nil {
			continue
		}
		if order.Intent.Instrument.ID != st.instrument.ID {
			continue
		}
		remaining := order.Intent.Steps - order.FilledSteps
		if remaining < 0 {
			return errors.New("execution: real order highwater exceeds quantity")
		}
		delta := remaining
		if order.Intent.Side == Sell {
			delta = -delta
		}
		result.ProjectedSteps, err = CheckedSteps(result.ProjectedSteps, delta)
		if err != nil {
			return err
		}
		// Allocation highwaters are included in the snapshot so projection never
		// assumes a real fill was evenly distributed across its strategies.
		for _, a := range order.Intent.Allocations {
			remaining := a.Steps - order.AllocationFilled[a.ID]
			if remaining < 0 {
				return errors.New("execution: allocation highwater exceeds quantity")
			}
			delta := remaining
			if a.Side == Sell {
				delta = -delta
			}
			key := lotKey{a.Strategy, a.Lot}
			st.projected[key], err = CheckedSteps(st.projected[key], delta)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// targetBudget is the post-target gross/collateral per strategy checked against limits.
type targetBudget struct {
	gross, collateral, previousCollateral map[StrategyID]dnum.Dec
}

// planTargets validates the executable targets, sets DesiredSteps and the per-lot Deltas, and
// returns the per-strategy exposure the targets imply.
func (st *coordState) planTargets(targets []ExecutableTarget, result *Coordination) (targetBudget, error) {
	b := targetBudget{
		gross:              make(map[StrategyID]dnum.Dec),
		collateral:         make(map[StrategyID]dnum.Dec),
		previousCollateral: make(map[StrategyID]dnum.Dec),
	}
	instrument, price, rate := st.instrument, st.observation.Price, st.risk.MarginRate
	seen := make(map[lotKey]bool)
	for _, lot := range st.snapshot.Lots {
		b.previousCollateral[lot.Strategy] = b.previousCollateral[lot.Strategy].Add(lot.Instrument.Collateral(lot.SignedSteps, st.marks[lot.Instrument.ID], rate))
	}
	for _, lot := range st.projectedLots {
		if lot.Instrument.ID != instrument.ID {
			b.collateral[lot.Strategy] = b.collateral[lot.Strategy].Add(lot.Instrument.Collateral(lot.SignedSteps, st.marks[lot.Instrument.ID], rate))
		}
	}
	for id, n := range st.otherGross {
		b.gross[id] = n
	}
	var err error
	for _, target := range targets {
		key := lotKey{target.Strategy, target.Lot}
		if !CanonicalID(string(target.Strategy)) || !CanonicalID(string(target.Lot)) || seen[key] || target.SignedSteps == -1<<63 || target.Instrument != "" && target.Instrument != instrument.ID {
			return b, errors.New("execution: invalid/duplicate executable target")
		}
		if !instrument.ShortAllowed() && target.SignedSteps < 0 {
			return b, RejectedAt(RejectSpotShort, "execution: short positions are not allowed on spot instrument", RejectionScope{Strategy: target.Strategy, Lot: target.Lot, Instrument: instrument.ID})
		}
		seen[key] = true
		result.DesiredSteps, err = CheckedSteps(result.DesiredSteps, target.SignedSteps)
		if err != nil {
			return b, err
		}
		b.gross[target.Strategy] = b.gross[target.Strategy].Add(instrument.RiskGross(target.SignedSteps, price))
		b.collateral[target.Strategy] = b.collateral[target.Strategy].Add(instrument.Collateral(target.SignedSteps, price, rate))
		delta, err := CheckedSteps(target.SignedSteps, -st.projected[key])
		if err != nil {
			return b, err
		}
		if d, ok := lotDelta(target, st.projected[key], delta); ok {
			result.Deltas = append(result.Deltas, d)
		}
	}
	for key, n := range st.projected {
		if n != 0 && !seen[key] {
			return b, errors.New("execution: account-combined plan omitted an active strategy lot")
		}
	}
	return b, nil
}

// lotDelta is the virtual delta moving a lot from projected steps by delta; ok is false for no change.
func lotDelta(target ExecutableTarget, projected, delta int64) (VirtualDelta, bool) {
	if delta == 0 {
		return VirtualDelta{}, false
	}
	side := Buy
	if delta < 0 {
		side = Sell
	}
	reducing := int64(0)
	if projected > 0 && delta < 0 || projected < 0 && delta > 0 {
		reducing = min(AbsSteps(projected), AbsSteps(delta))
	}
	return VirtualDelta{Strategy: target.Strategy, Lot: target.Lot, Side: side, Steps: AbsSteps(delta), ReducingSteps: reducing}, true
}

// checkStrategyBudgets enforces per-strategy gross/NAV-margin budgets and the virtual gross cap,
// and records VirtualGross.
func (st *coordState) checkStrategyBudgets(b targetBudget, result *Coordination) error {
	previousTotalGross := dnum.Zero
	for strategy, gross := range b.gross {
		limit, ok := st.risk.StrategyGrossLimits[strategy]
		if !ok || !limit.IsPositive() {
			return errors.New("execution: strategy gross budget exceeded")
		}
		result.VirtualGross = result.VirtualGross.Add(gross)
		previous := st.otherGross[strategy]
		for key, n := range st.original {
			if key.Strategy == strategy {
				previous = previous.Add(st.instrument.RiskGross(n, st.observation.Price))
			}
		}
		previousTotalGross = previousTotalGross.Add(previous)
		if gross.GreaterThan(previous) && gross.GreaterThan(limit) {
			return RejectedAt(RejectRiskLimit, "execution: strategy gross budget exceeded", RejectionScope{Strategy: strategy, Instrument: st.instrument.ID})
		}
		if b.collateral[strategy].GreaterThan(b.previousCollateral[strategy]) && b.collateral[strategy].GreaterThan(st.strategyNAV[strategy]) {
			return RejectedAt(RejectRiskLimit, "execution: strategy NAV margin budget exceeded", RejectionScope{Strategy: strategy, Instrument: st.instrument.ID})
		}
	}
	if result.VirtualGross.GreaterThan(previousTotalGross) && result.VirtualGross.GreaterThan(st.risk.MaxVirtualGross) {
		return Rejected(RejectRiskLimit, "execution: virtual gross exposure limit exceeded")
	}
	return nil
}

// planExecutionLegs turns the net delta from the projected position into at most two legs;
// the reducing leg precedes the increasing leg across a reversal.
func planExecutionLegs(projected, delta int64) []ExecutionLeg {
	if delta == 0 {
		return nil
	}
	side := Buy
	if delta < 0 {
		side = Sell
	}
	var legs []ExecutionLeg
	remaining := AbsSteps(delta)
	if projected > 0 && delta < 0 || projected < 0 && delta > 0 {
		reduce := min(AbsSteps(projected), remaining)
		legs = append(legs, ExecutionLeg{Side: side, Steps: reduce, ReduceOnly: true})
		remaining -= reduce
	}
	if remaining > 0 {
		legs = append(legs, ExecutionLeg{Side: side, Steps: remaining})
	}
	return legs
}
