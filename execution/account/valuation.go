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
}

// ValuationInput carries what the snapshot alone cannot know.
type ValuationInput struct {
	// Marks are the marks already resolved (by quote); every mark ValueSnapshot resolves is added to it.
	Marks map[string]dnum.Dec
	// RiskMarks is the portfolio-risk mark table of the order bridge, tried after Marks.
	RiskMarks map[string]dnum.Dec
	// PriceFor is the feed price of an instrument (zero: unknown), tried after the tables above.
	PriceFor func(inst ledger.Instrument) dnum.Dec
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
			if m := in.PriceFor(inst); m.IsPositive() && inst.ValidMark(m) {
				marks[inst.ID] = m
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
		return Valuation{}
	}

	marginRate := dnum.NewFromInt(1)
	if in.MarginRate != nil {
		if r := in.MarginRate(); r.IsPositive() {
			marginRate = r
		}
	}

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

	used := dnum.Zero
	for id, steps := range netSteps {
		if steps == 0 {
			continue
		}
		inst := instruments[id]
		if mark := fillInstrumentMark(inst, dnum.Zero, steps); mark.IsPositive() {
			used = used.Add(inst.Collateral(steps, mark, marginRate))
		}
	}
	available := equity.Sub(used)
	if available.IsNegative() {
		available = dnum.Zero
	}
	return Valuation{Equity: equity.InexactFloat64(), Available: available.InexactFloat64(), Valid: true}
}
