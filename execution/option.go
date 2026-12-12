package execution

import (
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/rule"
)

// EuropeanOption is a research/paper cash-settled European payoff. Premium and
// strike are settlement currency per underlying unit; QuantityStep*ContractSize
// is underlying units per ledger step. No physical delivery or early exercise.
// UnderlyingStressMax declares the scenario contract 0<=fixing<=bound. This is
// conservative collateral within that contract, NOT a live solvency guarantee.
//
// Venue-derived options (InstrumentFromBanexgMarket) also carry the exercise style and the delivery of the
// contract as data: "" is unknown. UnderlyingStressMax may then be zero (undeclared): a short option is margined
// from the venue's amount or the rule set's option margin model and the underlying's price instead (the Book's
// shortOptionMargin, which the account store's admission gate calls too). Without a declared bound the store's
// risk collateral of a written option is the strike notional (see Instrument.Collateral).
type EuropeanOption struct {
	UnderlyingID        string
	Right               string // call or put
	Strike              dnum.Dec
	ExpiryMS            int64
	UnderlyingStressMax dnum.Dec
	// Exercise is ExerciseEuropean, ExerciseAmerican, ExerciseBermudan or "" (unknown). The Book values every
	// option as a payoff at expiry; an American option can also be exercised early by an explicit
	// EventExercise.
	Exercise string `json:",omitempty"`
	// Delivery is DeliveryCash, DeliveryPhysical or "" (unknown, settled in cash at the intrinsic value).
	Delivery string `json:",omitempty"`
}

// Exercise styles and deliveries of EuropeanOption.
const (
	ExerciseEuropean = "european"
	ExerciseAmerican = "american"
	ExerciseBermudan = "bermudan"
	DeliveryCash     = "cash"
	DeliveryPhysical = "physical"
)

// Physical reports a physically delivered option: its expiry is not a cash payoff.
func (o EuropeanOption) Physical() bool { return o.Delivery == DeliveryPhysical }

// StressBounded reports that the research stress bound of the underlying is declared.
func (o EuropeanOption) StressBounded() bool { return o.UnderlyingStressMax.IsPositive() }

func (i Instrument) IsOption() bool { return i.Valuation == ValuationCashOption }

// IsSpot reports the full-value cash model (crypto spot, stocks, ETFs, bonds).
func (i Instrument) IsSpot() bool { return i.Valuation == ValuationSpot }

// IsInverse reports a contract settled in its base currency.
func (i Instrument) IsInverse() bool {
	return i.Valuation == ValuationInversePerpetual || i.Valuation == ValuationInverseFuture
}

// IsDated reports a contract with an expiry (futures and options).
func (i Instrument) IsDated() bool {
	return i.Valuation == ValuationLinearFuture || i.Valuation == ValuationInverseFuture || i.IsOption()
}

// IsCashSettled reports that a trade moves its full value through cash (spot and option premium), as opposed
// to the profit-and-loss settlement of linear and inverse contracts.
func (i Instrument) IsCashSettled() bool { return i.IsSpot() || i.IsOption() }

// ShortAllowed follows the rule set (short selling of a stock, any contract); a plain descriptor allows
// short positions for everything but the spot model.
func (i Instrument) ShortAllowed() bool {
	if i.Rules != nil {
		return i.Rules.ShortAllowed()
	}
	return !i.IsSpot()
}

// HasPerpetualFunding follows the rule set's funding flag; plain descriptors pay funding on perpetuals.
func (i Instrument) HasPerpetualFunding() bool {
	if i.Rules != nil {
		return i.Rules.Settlement().Funding
	}
	return i.Valuation == ValuationLinearPerpetual || i.Valuation == ValuationInversePerpetual
}

// Clone owns the optional descriptor; decimal values themselves are immutable.
// rulesAtTime is the rule set in force at atMS: the dated one when the descriptor has rule history, else Rules.
func (i Instrument) rulesAtTime(atMS int64) *rule.RuleSet {
	if i.RulesAt != nil && atMS > 0 {
		if rs := i.RulesAt(atMS); rs != nil {
			return rs
		}
	}
	return i.Rules
}

func (i Instrument) Clone() Instrument {
	if i.Option != nil {
		option := *i.Option
		i.Option = &option
	}
	if i.Bond != nil {
		bond := *i.Bond
		i.Bond = &bond
	}
	return i
}
func (i Instrument) ValidMark(p dnum.Dec) bool {
	return p.IsPositive() || i.IsOption() && p.IsZero()
}
func (i Instrument) CheckExecutionTime(atMS int64) error {
	if i.IsOption() && (i.Option == nil || atMS >= i.Option.ExpiryMS) {
		return errors.New("execution: option execution at or after expiry")
	}
	if i.Bond != nil && atMS >= i.Bond.MaturityAtMS() {
		return errors.New("execution: bond execution at or after maturity")
	}
	return nil
}
func (i Instrument) OptionPayoff(fixing dnum.Dec) dnum.Dec { return i.Option.Payoff(fixing) }

// Payoff is the intrinsic value per underlying unit at an underlying price: max(0, S-K) for a call, max(0, K-S)
// for a put.
func (o EuropeanOption) Payoff(fixing dnum.Dec) dnum.Dec {
	payoff := fixing.Sub(o.Strike)
	if o.Right == "put" {
		payoff = payoff.Neg()
	}
	return dnum.Max(dnum.Zero, payoff)
}

// Collateral and RiskGross are risk amounts: they are valued in the account's base currency when the
// descriptor carries a snapshot's valuation context (AccountSnapshot.Valued).
//
// Collateral reserves 100% notional for unleveraged spot, premium for long
// options and the entire stress payoff for short options, independently of
// perpetual margin rate. Across option contracts no payoff netting is assumed.
func (i Instrument) Collateral(steps int64, mark, perpetualRate dnum.Dec) dnum.Dec {
	return i.inBase(i.collateral(steps, mark, perpetualRate))
}

func (i Instrument) collateral(steps int64, mark, perpetualRate dnum.Dec) dnum.Dec {
	if i.IsSpot() {
		return i.Notional(absSteps(steps), mark)
	}
	if !i.IsOption() {
		return i.Notional(absSteps(steps), mark).Mul(perpetualRate)
	}
	if steps >= 0 {
		return i.Notional(steps, mark)
	}
	if !i.Option.StressBounded() {
		// No declared stress scenario: the strike notional bounds the loss of a written put and stands for a
		// written call's margin (admission uses the venue's amount or the rule set's model, never this). It is
		// never the premium alone and never zero.
		return i.Notional(absSteps(steps), i.Option.Strike)
	}
	bound := i.Option.Strike
	if i.Option.Right == "call" {
		bound = dnum.Max(dnum.Zero, i.Option.UnderlyingStressMax.Sub(i.Option.Strike))
	}
	return i.Notional(absSteps(steps), bound)
}

func tradeCash(i Instrument, side OrderSide, cost, realized, fee dnum.Dec) dnum.Dec {
	if !i.IsCashSettled() {
		return realized.Sub(fee)
	}
	if side == Buy {
		return cost.Neg().Sub(fee)
	}
	return cost.Sub(fee)
}

// RiskGross reports an option stress exposure (at least its premium), so a low
// premium cannot bypass a gross cap. Perpetual gross remains marked notional.
func (i Instrument) RiskGross(steps int64, mark dnum.Dec) dnum.Dec {
	if i.IsOption() {
		return i.inBase(dnum.Max(i.Notional(absSteps(steps), mark), i.collateral(steps, mark, dnum.NewFromInt(1))))
	}
	return i.inBase(i.Notional(absSteps(steps), mark))
}
