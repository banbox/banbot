package account

import (
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// Valuation is the account's equity and the funds free for new positions in the settlement currency: the one
// result every execution-backed account kind (an embedded SharedAccount, a Hub account read through a port)
// hands to the business layer. The business layer maps it onto strat.AccountMetrics in a single place (execution
// never imports strat).
type Valuation struct {
	Equity    float64
	Available float64
	Valid     bool
	// Stale tells that a live valuation used (or lacked) a price older than the freshness bound: the figures
	// may be shown, with PriceAtMS, but nothing may be sized, admitted or stopped from them.
	Stale bool
	// PriceAtMS is the time of the oldest mark whose time is known, 0 when none is.
	PriceAtMS int64
}

// ValuationInput carries what the snapshot alone cannot know.
type ValuationInput struct {
	// Marks are the marks already resolved (by quote); every mark ValueSnapshot resolves is added to it.
	Marks map[string]dnum.Dec
	// RiskMarks is the portfolio-risk mark table of the order bridge, tried after Marks.
	RiskMarks map[string]dnum.Dec
	// MarksAtMS is the time of the oldest of Marks, 0 when unknown.
	MarksAtMS int64
	// PriceFor is the feed price of an instrument (zero: unknown), tried after the tables above, with the time it
	// was observed; stale means it is older than the freshness bound.
	PriceFor func(inst ledger.Instrument) (mark dnum.Dec, atMS int64, stale bool)
	// Bounded marks a live valuation: a position marked at its cost, or without a mark, makes it stale.
	Bounded bool
	// MarginRate is the initial-margin rate of the account, resolved once the equity is known.
	MarginRate func() dnum.Dec
}

// ValueSnapshot values an account snapshot: equity with every position at its mark, and the funds left after the
// collateral of the positions and the working orders. An account without any activity is not valued (Valid
// false); so is one whose snapshot cannot be valued with the available marks. A mark falls back, in order, to the
// resolved quote, the risk marks, the feed price and the cost basis.
func ValueSnapshot(snapshot ledger.AccountSnapshot, in ValuationInput) Valuation {
	hasActivity := !snapshot.AccountSettledCash.IsZero() ||
		len(snapshot.ActualPositions) > 0 ||
		len(snapshot.Lots) > 0 ||
		snapshot.Checkpoint > 0
	if !hasActivity {
		return Valuation{}
	}
	stale, priceAt := false, in.MarksAtMS
	marks := in.Marks
	if marks == nil {
		marks = make(map[string]dnum.Dec)
	}
	fillInstrumentMark := func(inst ledger.Instrument, costBasis dnum.Dec, steps int64) dnum.Dec {
		if m, ok := marks[inst.ID]; ok && inst.ValidMark(m) {
			return m
		}
		if in.RiskMarks != nil {
			if m, ok := in.RiskMarks[inst.ID]; ok && inst.ValidMark(m) {
				marks[inst.ID] = m
				return m
			}
		}
		if in.PriceFor != nil {
			if m, atMS, old := in.PriceFor(inst); m.IsPositive() && inst.ValidMark(m) {
				marks[inst.ID] = m
				stale = stale || old
				if atMS > 0 && (priceAt == 0 || atMS < priceAt) {
					priceAt = atMS
				}
				return m
			}
		}
		absN := steps
		if absN < 0 {
			absN = -absN
		}
		if absN > 0 && !inst.IsOption() && costBasis.IsPositive() {
			denom := dnum.NewFromInt(absN).Mul(inst.QuantityStep).Mul(inst.ContractSize)
			if denom.IsPositive() {
				m := costBasis.Div(denom)
				if inst.ValidMark(m) {
					marks[inst.ID] = m
					stale = stale || in.Bounded
					return m
				}
			}
		}
		return dnum.Zero
	}

	for _, pos := range snapshot.ActualPositions {
		if pos.SignedSteps == 0 {
			continue
		}
		fillInstrumentMark(pos.Instrument, pos.CostBasis, pos.SignedSteps)
	}
	equity, err := snapshot.Equity(marks)
	if err != nil {
		return Valuation{Stale: in.Bounded}
	}

	marginRate := dnum.NewFromInt(1)
	if in.MarginRate != nil {
		if r := in.MarginRate(); r.IsPositive() {
			marginRate = r
		}
	}

	used, unpriced := usedCollateral(snapshot, marginRate, fillInstrumentMark)
	// a working order with no price commits funds that cannot be counted
	stale = stale || unpriced && in.Bounded
	available := equity.Sub(used)
	if available.IsNegative() {
		available = dnum.Zero
	}
	return Valuation{Equity: equity.InexactFloat64(), Available: available.InexactFloat64(), Valid: true,
		Stale: stale, PriceAtMS: priceAt}
}

// usedCollateral is the collateral of the net of positions and working orders at markOf; unpriced reports a
// holding or order that markOf has no price for.
func usedCollateral(snapshot ledger.AccountSnapshot, marginRate dnum.Dec, markOf func(ledger.Instrument, dnum.Dec, int64) dnum.Dec) (used dnum.Dec, unpriced bool) {
	netSteps := make(map[string]int64)
	instruments := make(map[string]ledger.Instrument)
	for _, pos := range snapshot.ActualPositions {
		if pos.SignedSteps != 0 {
			netSteps[pos.Instrument.ID] = pos.SignedSteps
			instruments[pos.Instrument.ID] = pos.Instrument
		}
	}
	for _, order := range snapshot.Orders {
		if order.State != ledger.OrderAcknowledged && order.State != ledger.OrderPartial {
			continue
		}
		if order.Intent.Conditional != nil {
			continue
		}
		rem := order.Intent.Steps - order.FilledSteps
		if rem <= 0 {
			continue
		}
		if order.Intent.Side == ledger.Sell {
			rem = -rem
		}
		id := order.Intent.Instrument.ID
		netSteps[id] += rem
		if _, ok := instruments[id]; !ok {
			instruments[id] = order.Intent.Instrument
		}
	}

	used = dnum.Zero
	for id, steps := range netSteps {
		if steps == 0 {
			continue
		}
		inst := instruments[id]
		if mark := markOf(inst, dnum.Zero, steps); mark.IsPositive() {
			used = used.Add(inst.Collateral(steps, mark, marginRate))
		} else {
			unpriced = true
		}
	}
	return used, unpriced
}
