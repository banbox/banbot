package ledger

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/market/rule"
)

// prepareRebalance is validate -> plan -> commit (rebalance.go). Everything in this file is the pure part:
// validateRebalance checks the request's shape, planRebalance turns the request, the account snapshot and a few
// injected facts into the immutable Plan plus per-instrument work, and planCrossing / planLegOrders /
// planConditionalOrders turn that work into the internal matches and the real orders. None of them reads or
// writes storage or the adapter, so every refusal rule is table-testable without a Store. The commit stage
// (prepareRebalance) is the only code that touches the Store.

// rebalanceFacts is everything planRebalance reads besides the request.
type RebalanceFacts struct {
	Key      AccountKey
	Snapshot AccountSnapshot
	// PostOnly reports that the adapter proves post-only support.
	PostOnly bool
	// ConditionalSupported reports whether the adapter can hold the reservation natively.
	ConditionalSupported func(ConditionalReservation) error
	// PreviousInstruments are the descriptors of the account's latest plan, kept for carried targets.
	PreviousInstruments []Instrument
}

// pendingRebalance is the planned work of one instrument.
type PendingRebalance struct {
	Request      InstrumentRebalance  `json:"-"`
	Coordination Coordination         `json:"-"`
	Observation  ExecutionObservation `json:"-"`
	Intents      []EligibleIntent     `json:"-"`
}

// rebalancePlan is the outcome of planRebalance.
type RebalancePlan struct {
	Plan          Plan
	Pending       []PendingRebalance
	Coordinations []Coordination
	// FrozenRisk is the request's risk context with the planning marks; every real order of the plan carries it.
	FrozenRisk PortfolioRisk
}

// rebalanceRequestHash is the identity hash a plan is stored with.
func RebalanceRequestHash(request CombinedRebalance) (string, error) {
	body, err := Payload(request)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256([]byte(body))
	return hex.EncodeToString(hash[:]), nil
}

// QuoteExpiredError marks a refusal because a quote was not valid at the decision time of the plan: it had expired by
// the time the plan was prepared (the clock moves while a tick gathers quotes, reads marks and prepares), or
// it was not visible yet. It says nothing about the ledger: the next tick reads a fresh quote.
type QuoteExpiredError struct{ Detail string }

func (e *QuoteExpiredError) Error() string { return "execution: " + e.Detail }

// ErrQuoteExpired builds a QuoteExpiredError.
func ErrQuoteExpired(detail string) error { return &QuoteExpiredError{Detail: detail} }

// validateRebalance checks the identity and validity window of a request.
func ValidateRebalance(request CombinedRebalance) error {
	if !CanonicalID(request.PlanID) || request.Sequence < 0 || request.DecisionMS < 0 || request.ExpiresMS <= request.DecisionMS || len(request.Requests) == 0 {
		return errors.New("execution: invalid combined rebalance")
	}
	return nil
}

type contributorKey struct {
	strategy StrategyID
	lot      VirtualLotID
	side     OrderSide
	kind     IntentKind
}

// planInstrument validates one instrument's request and builds its coordination, constraints and intents.
func planInstrument(request CombinedRebalance, r InstrumentRebalance, facts RebalanceFacts, plan *Plan) (PendingRebalance, error) {
	var p PendingRebalance
	if err := r.Instrument.Validate(); err != nil {
		return p, err
	}
	for _, reservation := range r.ConditionalReservations {
		if err := reservation.Validate(); err != nil {
			return p, err
		}
		if reservation.Intent.Account != facts.Key || reservation.Intent.Instrument != r.Instrument.ID {
			return p, errors.New("execution: foreign conditional reservation")
		}
		if err := facts.ConditionalSupported(reservation); err != nil {
			return p, err
		}
		plan.ConditionalIntents = append(plan.ConditionalIntents, reservation)
	}
	plan.ContributorConstraints = append(plan.ContributorConstraints, r.IntentConstraints...)
	plan.Instruments = append(plan.Instruments, r.Instrument)
	plan.RebalancedInstruments = append(plan.RebalancedInstruments, r.Instrument.ID)
	plan.RiskValidUntilMS = min(plan.RiskValidUntilMS, r.Quote.ValidUntilMS)
	q := r.Quote
	if !q.Bid.IsPositive() || q.Ask.LessThan(q.Bid) || q.AtMS > q.ReceivedMS || q.ReceivedMS > request.DecisionMS || q.ValidUntilMS <= request.DecisionMS {
		return p, ErrQuoteExpired("rebalance quote not visible/valid")
	}
	units, _ := q.Bid.Add(q.Ask).Mul(dnum.RequireFromString("0.5")).QuoRem(r.Instrument.PriceTick, 0)
	price := units.Mul(r.Instrument.PriceTick)
	if price.LessThan(q.Bid) || price.GreaterThan(q.Ask) {
		return p, errors.New("execution: no quote-compatible midpoint tick")
	}
	observation := ExecutionObservation{Price: price, Bid: q.Bid, Ask: q.Ask, AtMS: q.AtMS, ValidUntilMS: q.ValidUntilMS, Bar: q.Bar}
	coordination, err := Coordinate(facts.Snapshot, r.Targets, r.Instrument, observation, request.Risk)
	if err != nil {
		return p, err
	}
	reducing := int64(0)
	for _, leg := range coordination.Legs {
		if leg.ReduceOnly {
			reducing = leg.Steps
		}
		if leg.Steps < r.Instrument.MinSteps || !leg.ReduceOnly && r.Instrument.Notional(leg.Steps, price).LessThan(r.Instrument.MinNotional) {
			if leg.ReduceOnly {
				reducing = 0
			}
			return p, &VenueMinimumError{Instrument: r.Instrument.ID, Side: leg.Side, Steps: leg.Steps, ReduceOnly: leg.ReduceOnly, Reducing: reducing}
		}
	}
	p = PendingRebalance{Request: r, Coordination: coordination, Observation: observation}
	// the budget checks read risk amounts in the account's base currency
	if p.Request.Instrument, err = facts.Snapshot.Valued(r.Instrument); err != nil {
		return p, err
	}
	constraints := make(map[contributorKey]EligibleIntent)
	exclusive := ExclusiveOrderLot(facts.Snapshot, r.Instrument.ID, r.Targets, r.IntentConstraints)
	for _, constraint := range r.IntentConstraints {
		if constraint.VenueLimit != nil && !exclusive {
			return p, errors.New("execution: resting limit conflicts with another instrument contributor")
		}
		if constraint.Conditions.PostOnly && !facts.PostOnly {
			return p, errors.New("execution: adapter does not prove post-only support")
		}
		if err := constraint.Validate(); err != nil {
			return p, err
		}
		key := contributorKey{constraint.Strategy, constraint.Lot, constraint.Side, constraint.Kind}
		if constraint.Account != facts.Key || constraint.Instrument != r.Instrument.ID {
			return p, errors.New("execution: foreign contributor condition")
		}
		if _, ok := constraints[key]; ok {
			return p, errors.New("execution: duplicate contributor condition")
		}
		constraints[key] = constraint
	}
	for _, target := range r.Targets {
		target.Instrument = r.Instrument.ID
		plan.Targets = append(plan.Targets, target)
	}
	for _, delta := range coordination.Deltas {
		for _, part := range []struct {
			kind  IntentKind
			steps int64
		}{{ExitIntent, delta.ReducingSteps}, {EntryIntent, delta.Steps - delta.ReducingSteps}} {
			if part.steps == 0 {
				continue
			}
			intent := EligibleIntent{ID: VirtualIntentID("virtual-" + RebalanceID(request.PlanID, "/", r.Instrument.ID, "/", delta.Strategy, "/", delta.Lot, "/", part.kind)), Account: facts.Key, Strategy: delta.Strategy, Lot: delta.Lot, Instrument: r.Instrument.ID, Kind: part.kind, Side: delta.Side, QuantitySteps: part.steps, State: Eligible, Conditions: IntentConditions{CreatedBar: q.Bar}}
			if constraint, ok := constraints[contributorKey{delta.Strategy, delta.Lot, delta.Side, part.kind}]; ok {
				available, err := constraint.AvailableForSubmission(price, request.DecisionMS, q.Bar)
				if err != nil || available < part.steps {
					return p, errors.Join(errors.New("execution: contributor is not eligible for frozen target delta"), err)
				}
				intent.Conditions = constraint.Conditions
				intent.VenueLimit = constraint.VenueLimit
				intent.Triggered, intent.TrailingActive, intent.TrailingAnchor = constraint.Triggered, constraint.TrailingActive, constraint.TrailingAnchor
			}
			p.Intents = append(p.Intents, intent)
			plan.Intents = append(plan.Intents, intent)
		}
	}
	return p, nil
}

// carryDescriptors appends the instrument descriptors that carried targets need.
func carryDescriptors(request CombinedRebalance, facts RebalanceFacts, seen map[string]bool, plan *Plan) error {
	descriptors := make(map[string]Instrument)
	for _, instrument := range facts.PreviousInstruments {
		descriptors[instrument.ID] = instrument
	}
	for _, instrument := range request.CarryInstruments {
		if err := instrument.Validate(); err != nil {
			return err
		}
		if seen[instrument.ID] {
			return errors.New("execution: carried descriptor overlaps execution instrument")
		}
		descriptors[instrument.ID] = instrument
	}
	added := make(map[string]bool)
	for _, target := range request.CarryTargets {
		if added[target.Instrument] {
			continue
		}
		instrument, ok := descriptors[target.Instrument]
		if !ok {
			return errors.New("execution: carried target requires preserved instrument descriptor")
		}
		plan.Instruments = append(plan.Instruments, instrument)
		added[target.Instrument] = true
	}
	return nil
}

// checkCombinedBudget refuses a combined target that exceeds the account or a strategy budget. It returns the
// marks the plan was valued at.
func checkCombinedBudget(request CombinedRebalance, snapshot AccountSnapshot, pending []PendingRebalance, instruments []Instrument, carryTargets []ExecutableTarget, seen map[string]bool) (map[string]dnum.Dec, error) {
	projectedLots, projectedPositions, err := ReservedCarriedExposure(snapshot, carryTargets, instruments)
	if err != nil {
		return nil, err
	}
	// Account net margin is checked for the combined target, rather than
	// granting every instrument its own copy of the account equity budget.
	desiredMargin := dnum.Zero
	gross := dnum.Zero
	for _, p := range pending {
		desiredMargin = desiredMargin.Add(p.Request.Instrument.Collateral(p.Coordination.DesiredSteps, p.Observation.Price, request.Risk.MarginRate))
		for _, t := range p.Request.Targets {
			gross = gross.Add(p.Request.Instrument.BaseNotional(AbsSteps(t.SignedSteps), p.Observation.Price))
		}
	}
	for _, position := range projectedPositions {
		if !seen[position.Instrument.ID] {
			mark, ok := request.Risk.Marks[position.Instrument.ID]
			if !ok {
				return nil, errors.New("execution: missing untouched actual mark")
			}
			desiredMargin = desiredMargin.Add(position.Collateral(mark, request.Risk.MarginRate))
		}
	}
	marks := make(map[string]dnum.Dec)
	for id, mark := range request.Risk.Marks {
		marks[id] = mark
	}
	for _, p := range pending {
		marks[p.Request.Instrument.ID] = p.Observation.Price
	}
	equity, err := snapshot.Equity(marks)
	if err != nil {
		return nil, err
	}
	currentMargin := dnum.Zero
	for _, p := range pending {
		currentMargin = currentMargin.Add(p.Request.Instrument.Collateral(p.Coordination.ProjectedSteps, p.Observation.Price, request.Risk.MarginRate))
	}
	for _, position := range projectedPositions {
		if !seen[position.Instrument.ID] {
			currentMargin = currentMargin.Add(position.Collateral(marks[position.Instrument.ID], request.Risk.MarginRate))
		}
	}
	previousGross := make(map[StrategyID]dnum.Dec)
	combinedGross := make(map[StrategyID]dnum.Dec)
	strategyCollateral := make(map[StrategyID]dnum.Dec)
	previousCollateral := make(map[StrategyID]dnum.Dec)
	for _, lot := range snapshot.Lots {
		previousCollateral[lot.Strategy] = previousCollateral[lot.Strategy].Add(lot.Instrument.Collateral(lot.SignedSteps, marks[lot.Instrument.ID], request.Risk.MarginRate))
	}
	nav := make(map[StrategyID]dnum.Dec)
	for strategy, cash := range snapshot.StrategyCash() {
		nav[strategy] = cash
	}
	for _, lot := range snapshot.Lots {
		mark, ok := marks[lot.Instrument.ID]
		if !ok || !lot.Instrument.ValidMark(mark) {
			return nil, errors.New("execution: missing combined strategy valuation mark")
		}
		amount := lot.Instrument.RiskGross(lot.SignedSteps, mark)
		if seen[lot.Instrument.ID] {
			previousGross[lot.Strategy] = previousGross[lot.Strategy].Add(amount)
		}
		nav[lot.Strategy] = nav[lot.Strategy].Add(lot.EquityValue(mark))
	}
	for _, lot := range projectedLots {
		if !seen[lot.Instrument.ID] {
			mark, ok := marks[lot.Instrument.ID]
			if !ok || !lot.Instrument.ValidMark(mark) {
				return nil, errors.New("execution: projected lot mark missing")
			}
			combinedGross[lot.Strategy] = combinedGross[lot.Strategy].Add(lot.RiskGross(mark))
			previousGross[lot.Strategy] = previousGross[lot.Strategy].Add(lot.RiskGross(mark))
			strategyCollateral[lot.Strategy] = strategyCollateral[lot.Strategy].Add(lot.Collateral(mark, request.Risk.MarginRate))
		}
	}
	for _, p := range pending {
		for _, target := range p.Request.Targets {
			combinedGross[target.Strategy] = combinedGross[target.Strategy].Add(p.Request.Instrument.RiskGross(target.SignedSteps, p.Observation.Price))
			strategyCollateral[target.Strategy] = strategyCollateral[target.Strategy].Add(p.Request.Instrument.Collateral(target.SignedSteps, p.Observation.Price, request.Risk.MarginRate))
		}
	}
	oldTotalGross := dnum.Zero
	gross = dnum.Zero
	for strategy, amount := range combinedGross {
		limit, ok := request.Risk.StrategyGrossLimits[strategy]
		if !ok || !limit.IsPositive() {
			return nil, errors.New("execution: missing combined strategy gross limit")
		}
		if amount.GreaterThan(previousGross[strategy]) && amount.GreaterThan(limit) || strategyCollateral[strategy].GreaterThan(previousCollateral[strategy]) && strategyCollateral[strategy].GreaterThan(nav[strategy]) {
			return nil, RejectedAt(RejectRiskLimit, "execution: combined strategy gross/NAV budget exceeded", RejectionScope{Strategy: strategy})
		}
		gross = gross.Add(amount)
		oldTotalGross = oldTotalGross.Add(previousGross[strategy])
	}
	if desiredMargin.GreaterThan(currentMargin) && (desiredMargin.GreaterThan(request.Risk.MaxAccountMargin) || desiredMargin.GreaterThan(equity)) || gross.GreaterThan(oldTotalGross) && gross.GreaterThan(request.Risk.MaxVirtualGross) {
		return nil, Rejected(RejectRiskLimit, "execution: combined account budget exceeded")
	}
	return marks, nil
}

// planRebalance is the pure planning stage: it validates every instrument, the carried targets and the combined
// budgets and returns the immutable plan with the per-instrument work. requestHash is rebalanceRequestHash.
func PlanRebalance(request CombinedRebalance, requestHash string, facts RebalanceFacts) (RebalancePlan, error) {
	var out RebalancePlan
	plan := Plan{ID: request.PlanID, Sequence: request.Sequence, DecisionMS: request.DecisionMS, ExpiresMS: request.ExpiresMS, Intents: append([]EligibleIntent(nil), request.CarryIntents...), CarriedIntents: append([]EligibleIntent(nil), request.CarryIntents...), RequestHash: requestHash}
	plan.RiskValidUntilMS = request.ExpiresMS
	seen := make(map[string]bool)
	for _, r := range request.Requests {
		if seen[r.Instrument.ID] {
			return out, errors.New("execution: duplicate rebalance instrument")
		}
		seen[r.Instrument.ID] = true
	}
	type targetKey struct {
		instrument string
		strategy   StrategyID
		lot        VirtualLotID
	}
	carried := make(map[targetKey]bool)
	for _, target := range request.CarryTargets {
		key := targetKey{target.Instrument, target.Strategy, target.Lot}
		if !CanonicalID(target.Instrument) || !CanonicalID(string(target.Strategy)) || !CanonicalID(string(target.Lot)) || target.SignedSteps == -1<<63 || seen[target.Instrument] || carried[key] {
			return out, errors.New("execution: invalid/duplicate untouched carried target")
		}
		carried[key] = true
		plan.CarriedTargets = append(plan.CarriedTargets, target)
		plan.Targets = append(plan.Targets, target)
	}
	for _, r := range request.Requests {
		p, err := planInstrument(request, r, facts, &plan)
		if err != nil {
			return out, err
		}
		out.Pending = append(out.Pending, p)
		out.Coordinations = append(out.Coordinations, p.Coordination)
	}
	if err := carryDescriptors(request, facts, seen, &plan); err != nil {
		return out, err
	}
	marks, err := checkCombinedBudget(request, facts.Snapshot, out.Pending, plan.Instruments, request.CarryTargets, seen)
	if err != nil {
		return out, err
	}
	out.Plan = plan
	out.FrozenRisk = request.Risk
	out.FrozenRisk.Marks = marks
	return out, nil
}

// crossing is the internal netting of one instrument's opposing intents.
type crossing struct {
	Matches   []InternalMatch
	Remaining map[VirtualIntentID]int64 // steps left for real orders
}

// planCrossing nets opposing eligible deltas of an instrument at the frozen midpoint, in stable id order.
func PlanCrossing(p PendingRebalance, planID string, decisionMS int64) (crossing, error) {
	out := crossing{Remaining: make(map[VirtualIntentID]int64)}
	var buys, sells []EligibleIntent
	for _, intent := range p.Intents {
		out.Remaining[intent.ID] = intent.QuantitySteps
		if intent.Side == Buy {
			buys = append(buys, intent)
		} else {
			sells = append(sells, intent)
		}
	}
	sort.Slice(buys, func(a, b int) bool { return buys[a].ID < buys[b].ID })
	sort.Slice(sells, func(a, b int) bool { return sells[a].ID < sells[b].ID })
	for _, buy := range buys {
		for _, sell := range sells {
			steps := min(out.Remaining[buy.ID], out.Remaining[sell.ID])
			if steps == 0 {
				continue
			}
			// A strategy closing its own long and short lots of one
			// instrument crosses them internally: both lots close at
			// the same price with no exposure change and no venue
			// order. Any other same-strategy opposition (opening both
			// directions, or flipping) still needs target consolidation.
			if buy.Strategy == sell.Strategy && !(buy.Kind == ExitIntent && sell.Kind == ExitIntent) {
				return out, RejectedAt(RejectSelfCross, "execution: self-cross requires target consolidation", RejectionScope{Strategy: buy.Strategy, Instrument: p.Request.Instrument.ID})
			}
			if buy.Conditions.PostOnly || sell.Conditions.PostOnly {
				return out, errors.New("execution: post-only contributor cannot be internally crossed")
			}
			id := "internal-" + RebalanceID(planID, "/", buy.ID, "/", sell.ID)
			out.Matches = append(out.Matches, InternalMatch{ID: id, PlanID: planID, Instrument: p.Request.Instrument, BuyIntent: buy.ID, SellIntent: sell.ID, Steps: steps, Quote: p.Request.Quote, AtMS: decisionMS})
			out.Remaining[buy.ID] -= steps
			out.Remaining[sell.ID] -= steps
		}
	}
	return out, nil
}

// planLegOrders builds the real orders of the coordinated legs and allocates the residual intents to them. offsets
// are the open/close flags of the legs (nil when the market has none). remaining is consumed.
func PlanLegOrders(p PendingRebalance, remaining map[VirtualIntentID]int64, legs []ExecutionLeg, offsets []rule.Offset, planID string, risk *PortfolioRisk) ([]OrderIntent, error) {
	var orders []OrderIntent
	var prerequisite string
	for n, leg := range legs {
		order := OrderIntent{ID: fmt.Sprintf("%s-%s-%02d", planID, p.Request.Instrument.ID, n), PlanID: planID, Instrument: p.Request.Instrument, Side: leg.Side, Steps: leg.Steps, Observation: p.Observation, ReduceOnly: leg.ReduceOnly, Risk: risk}
		if offsets != nil {
			order.Offset = offsets[n]
		}
		if prerequisite != "" {
			order.RequiresFilled = []string{prerequisite}
		}
		left := leg.Steps
		for _, intent := range p.Intents {
			if intent.Side != leg.Side || remaining[intent.ID] == 0 {
				continue
			}
			steps := min(left, remaining[intent.ID])
			if steps == 0 {
				continue
			}
			order.Allocations = append(order.Allocations, FillAllocation{ID: string(intent.ID), IntentID: intent.ID, Strategy: intent.Strategy, Lot: intent.Lot, Side: intent.Side, Kind: intent.Kind, Steps: steps})
			limit := intent.Conditions.Limit
			order.PostOnly = order.PostOnly || intent.Conditions.PostOnly
			if limit.IsPositive() {
				_, remainder := limit.QuoRem(p.Request.Instrument.PriceTick, 0)
				if !remainder.IsZero() {
					return nil, RejectedAt(RejectLimitOffTick, "execution: contributor limit violates instrument tick", RejectionScope{Strategy: intent.Strategy, Lot: intent.Lot, Instrument: p.Request.Instrument.ID, Kind: intent.Kind})
				}
				if order.Limit.IsZero() || leg.Side == Buy && limit.LessThan(order.Limit) || leg.Side == Sell && limit.GreaterThan(order.Limit) {
					order.Limit = limit
				}
			}
			remaining[intent.ID] -= steps
			left -= steps
		}
		if left != 0 {
			return nil, errors.New("execution: residual allocation does not conserve coordinated real leg")
		}
		orders = append(orders, order)
		if leg.ReduceOnly {
			prerequisite = order.ID
		}
	}
	for _, units := range remaining {
		if units != 0 {
			return nil, errors.New("execution: unallocated strategy delta after crossing")
		}
	}
	return orders, nil
}

// planConditionalOrders builds the reduce-only native conditional orders of an instrument's reservations.
func PlanConditionalOrders(p PendingRebalance, planID string, risk *PortfolioRisk) []OrderIntent {
	var orders []OrderIntent
	for _, reservation := range p.Request.ConditionalReservations {
		condition := reservation.Condition
		intent := reservation.Intent
		orders = append(orders, OrderIntent{ID: "conditional-" + RebalanceID(planID, intent.ID), PlanID: planID, Instrument: p.Request.Instrument, Side: intent.Side, Steps: intent.QuantitySteps, Limit: condition.Limit, Observation: p.Observation, ReduceOnly: true, Risk: risk, Conditional: &condition,
			Allocations: []FillAllocation{{ID: string(intent.ID), IntentID: intent.ID, Strategy: intent.Strategy, Lot: intent.Lot, Side: intent.Side, Kind: ExitIntent, Steps: intent.QuantitySteps}}})
	}
	return orders
}

// NoWork reports that the plan creates no execution: no new intent, no real or conditional order and no internal
// match, so committing it would only record its declarations (targets, constraints, carried intents).
func (p RebalancePlan) NoWork() bool {
	if len(p.Plan.ConditionalIntents) != 0 {
		return false
	}
	for _, pending := range p.Pending {
		if len(pending.Intents) != 0 || len(pending.Coordination.Legs) != 0 || len(pending.Request.ConditionalReservations) != 0 {
			return false
		}
	}
	return true
}

// SameDecision reports whether two plans declare the same execution state: identical targets, carried members,
// contributor constraints, open intents and instrument descriptors. Identity (ID, Sequence, RequestHash) and the
// clocks (DecisionMS, ExpiresMS, RiskValidUntilMS) are ignored: a plan is frozen at one decision time, and the
// same declarations restated at a later time change nothing.
func (p Plan) SameDecision(other Plan) bool {
	for _, plan := range []*Plan{&p, &other} {
		plan.ID, plan.Sequence, plan.RequestHash = "", 0, ""
		plan.DecisionMS, plan.ExpiresMS, plan.RiskValidUntilMS = 0, 0, 0
	}
	a, errA := Payload(p)
	b, errB := Payload(other)
	return errA == nil && errB == nil && a == b
}
