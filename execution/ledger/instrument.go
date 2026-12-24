package ledger

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/internal/startfail"
	"github.com/banbox/banbot/market/rule"
)

// ErrUnsupported marks a market feature the ledger does not implement. errors.Is matches every
// *UnsupportedError; Feature says which one.
var ErrUnsupported = startfail.Sentinel("unsupported_by_ledger", "execution: not supported")

// UnsupportedError names a feature that is not implemented, for an instrument when one is involved.
type UnsupportedError struct {
	Feature    string
	Instrument string
}

func (e *UnsupportedError) Error() string {
	if e.Instrument == "" {
		return "execution: " + e.Feature + " is not supported"
	}
	return "execution: " + e.Feature + " is not supported (" + e.Instrument + ")"
}

func (e *UnsupportedError) Is(target error) bool { return target == ErrUnsupported }

func Unsupported(feature, instrument string) error {
	return &UnsupportedError{Feature: feature, Instrument: instrument}
}

// InstrumentSpec is what NewInstrument needs besides the rule set: the ledger identity and the facts a rule
// set does not carry.
type InstrumentSpec struct {
	// ID is the ledger identity of the instrument, unique within the account (the caller's sid or symbol).
	ID    string
	Rules *rule.RuleSet
	// MoneyScale is the number of decimals of the settlement currency.
	MoneyScale int32
	// ExpiryMS is the last trading time of a dated contract (0 when unknown).
	ExpiryMS int64
	// Calendar is the id of the instrument's trading calendar (see Instrument.Calendar).
	Calendar string
	// Option is required for option rule sets: strike, right, expiry and the underlying's ledger id. Its
	// exercise style and delivery default to the rule set's facts (Spec.Exercise, Settlement.Delivery).
	Option *EuropeanOption
	// Bond holds the terms of a bond instrument (coupon schedule, accrued interest, redemption).
	Bond *BondTerms
	// RulesAt is the rule set in force at a time (see Instrument.RulesAt); History lists every rule set it can
	// return: the quantity step and tick of the descriptor are the finest of Rules and History, so that the
	// quantity of an order checked under any of them is a whole number of steps.
	RulesAt func(atMS int64) *rule.RuleSet
	History []*rule.RuleSet
}

// finestTick is the smallest price step of a sizing rule: its tick, or the finest band of its ladder.
func finestTick(sizing rule.Sizing) float64 {
	tick := sizing.Tick
	if len(sizing.Ticks) > 0 {
		tick = 0
		for _, band := range sizing.Ticks {
			if band.Tick > 0 && (tick == 0 || band.Tick < tick) {
				tick = band.Tick
			}
		}
	}
	return tick
}

// NewInstrument derives a ledger instrument from a rule set. The valuation model follows the rules:
//
//   - option kind: an option valued as a payoff at expiry, premium paid in cash (needs spec.Option). Cash
//     settlement pays the intrinsic value, physical delivery is auto-closed or exercised (Settlement.ExercisePolicy);
//     inverse (coin-margined) options are not supported;
//   - margin mode "cash" (full payment): the spot model, for crypto spot, stocks, ETFs and bonds;
//   - otherwise a contract settled by profit and loss: inverse when the rule set says so, dated when the
//     kind is a future, else perpetual (perpetual swaps, margin FX and CFDs).
//
// Units come from the same rule set: quantity step (the smallest increment the venue accepts), contract
// multiplier, the finest tick of the price ladder, minimum quantity and notional, settlement currency.
func NewInstrument(spec InstrumentSpec) (Instrument, error) {
	var none Instrument
	rs := spec.Rules
	if rs == nil || !CanonicalID(spec.ID) {
		return none, errors.New("execution: instrument needs an identity and a rule set")
	}
	facts := rs.Spec()
	sizing, margin, settle := rs.Sizing(), rs.Margin(), rs.Settlement()
	stepF := sizing.QtyStep
	if !(stepF > 0) {
		stepF = sizing.Lot
	}
	if !(stepF > 0) {
		return none, fmt.Errorf("execution: rule set of %s has no quantity step", spec.ID)
	}
	tickF := finestTick(sizing)
	for _, other := range spec.History {
		if other == nil {
			continue
		}
		osz := other.Sizing()
		step := osz.QtyStep
		if !(step > 0) {
			step = osz.Lot
		}
		if step > 0 && step < stepF {
			stepF = step
		}
		if tk := finestTick(osz); tk > 0 && (tickF <= 0 || tk < tickF) {
			tickF = tk
		}
	}
	if !(tickF > 0) {
		return none, fmt.Errorf("execution: rule set of %s has no price tick", spec.ID)
	}
	step, err1 := DecimalBoundary(stepF)
	tick, err2 := DecimalBoundary(tickF)
	size, err3 := DecimalBoundary(rs.Multiplier())
	minNotional, err4 := DecimalBoundary(sizing.MinNotional)
	if err := errors.Join(err1, err2, err3, err4); err != nil {
		return none, err
	}
	minQty := math.Max(sizing.MinQty, 0)
	minSteps := math.Ceil(minQty/stepF - 1e-9)
	if minSteps > math.MaxInt64/2 {
		return none, errors.New("execution: minimum quantity exceeds step range")
	}
	currency := facts.Settle
	if currency == "" {
		currency = facts.Quote
	}
	out := Instrument{ID: spec.ID, SettlementCurrency: currency, QuantityStep: step, ContractSize: size, PriceTick: tick,
		MoneyScale: spec.MoneyScale, MinSteps: int64(minSteps), MinNotional: minNotional, Calendar: spec.Calendar, Rules: rs,
		RulesAt: spec.RulesAt}
	switch {
	case facts.Kind == rule.KindOption:
		if spec.Option == nil {
			return none, Unsupported("option without its payoff descriptor (strike, right, expiry, underlying)", spec.ID)
		}
		if rs.Inverse() {
			return none, Unsupported("inverse (coin-margined) option", spec.ID)
		}
		option := *spec.Option
		if option.Exercise == "" {
			option.Exercise = facts.Exercise
		}
		if option.Delivery == "" {
			option.Delivery = settle.Delivery
		}
		out.Valuation, out.Option, out.ExpiryMS = ValuationCashOption, &option, option.ExpiryMS
	case margin.Mode == "cash":
		if rs.Inverse() {
			return none, Unsupported("inverse valuation of a fully paid instrument", spec.ID)
		}
		out.Valuation = ValuationSpot
		if spec.Bond != nil {
			bond := *spec.Bond
			if bond.QtyUnit == "" {
				bond.QtyUnit = facts.QtyUnit
			}
			out.Bond = &bond
		}
	default:
		dated := facts.Kind == rule.KindFuture
		switch {
		case rs.Inverse() && dated:
			out.Valuation = ValuationInverseFuture
		case rs.Inverse():
			out.Valuation = ValuationInversePerpetual
		case dated:
			out.Valuation = ValuationLinearFuture
		default:
			out.Valuation = ValuationLinearPerpetual
		}
		if dated {
			out.ExpiryMS = spec.ExpiryMS
		}
	}
	if spec.Bond != nil && out.Bond == nil {
		return none, Unsupported("bond terms on an instrument that is not fully paid", spec.ID)
	}
	facts.Override = nil
	body, err := Payload(struct {
		Profile     string
		Facts       rule.Spec
		Tradability rule.Tradability
		Sizing      rule.Sizing
		Margin      rule.Margin
		Settlement  rule.Settlement
		Position    rule.PositionMode
		Fees        []rule.FeeDef
		Multiplier  float64
		Units       Instrument
	}{rs.Profile(), facts, rs.Tradability(), sizing, margin, settle, rs.Position(), rs.Fees(), rs.Multiplier(), out})
	if err != nil {
		return none, err
	}
	hash := sha256.Sum256([]byte(body))
	out.Version = ruleVersionPrefix + hex.EncodeToString(hash[:])
	return out, out.validateBook()
}

// ruleVersionPrefix marks the version of a descriptor derived from a rule set. Such a descriptor must be
// re-bound to its rules after decoding; it never silently degrades to a plain one.
const ruleVersionPrefix = "rule-"

// RuleBound reports whether the descriptor was derived from a rule set (whether or not Rules is attached).
func (i Instrument) RuleBound() bool {
	return len(i.Version) > len(ruleVersionPrefix) && i.Version[:len(ruleVersionPrefix)] == ruleVersionPrefix
}

// ErrRulesUnbound is returned when a rule-derived descriptor reaches the ledger without its rule set.
var ErrRulesUnbound = errors.New("execution: instrument rules are not bound")

// Hedged reports two-sided positions (long and short kept separately).
func (i Instrument) Hedged() bool { return i.Rules != nil && i.Rules.Hedged() }

// UsesOffsets reports whether orders and fills of the instrument carry an open/close flag.
func (i Instrument) UsesOffsets() bool {
	return i.Rules != nil && (i.Rules.Hedged() || i.Rules.Position().Cover != "none")
}

// SellLockDays is N of the T+N sell lock.
func (i Instrument) SellLockDays() int {
	if i.Rules == nil {
		return 0
	}
	return i.Rules.SellLockDays()
}

func (i Instrument) Settlement() rule.Settlement {
	if i.Rules == nil {
		return rule.Settlement{CashReuse: true, Funding: i.HasPerpetualFunding()}
	}
	return i.Rules.Settlement()
}

// Quantity converts steps to the float quantity the rule set works in.
//
// The product is formed in decimal and rounded to float64 once, so the result is the float nearest to the exact
// quantity (87 steps of 0.001 give 0.087, not 87*0.001 = 0.08700000000000001).
func (i Instrument) Quantity(steps int64) float64 {
	return i.QuantityStep.Mul(dnum.NewFromInt(steps)).InexactFloat64()
}

// StepsOf converts a rule-set quantity to steps; ok is false when it is not on the step lattice.
func (i Instrument) StepsOf(qty float64) (int64, bool) {
	step := i.QuantityStep.InexactFloat64()
	if !(step > 0) || math.IsNaN(qty) || math.IsInf(qty, 0) {
		return 0, false
	}
	n := math.Round(qty / step)
	if math.Abs(n) > math.MaxInt64/2 || math.Abs(qty-n*step) > step*1e-6 {
		return 0, false
	}
	return int64(n), true
}

// pnl is the profit of closing a position on side whose basis is the open notional, against the notional
// at the closing or marking price.
func (i Instrument) Pnl(long bool, basis, value dnum.Dec) dnum.Dec {
	return i.Model().PnL(long, basis, value)
}

// MarginLiquidates reports whether positions of the instrument can be force-closed for margin: never when
// the rule set says they are fully paid. Plain descriptors keep the contract assumption (everything but spot).
func (i Instrument) MarginLiquidates() bool {
	if i.Rules != nil {
		return i.Rules.Margin().Mode != "cash"
	}
	return i.Model().Margin.Liquidates()
}

// Plain returns the same units as a plain descriptor: no rule set, and a version outside the rule-derived
// namespace. A plain instrument is matched and charged by the simulator's flat model and passes no rule
// checks; hosts that have not moved to rule-driven execution use it to keep their behaviour unchanged.
func (i Instrument) Plain() Instrument {
	if !i.RuleBound() {
		return i
	}
	i.Rules = nil
	i.Version = "units-" + i.Version[len(ruleVersionPrefix):]
	return i
}

// StartRefusal implements startfail.Refusal.
func (e *UnsupportedError) StartRefusal() (string, map[string]any) {
	return "unsupported_by_ledger", nil
}
