package ledger

import (
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/rule"
)


// Per-instrument strategies. What differs between asset classes is not a branch in the Book or the Store but a
// small interface, selected once per instrument from its Valuation (derived from its rule set by NewInstrument)
// and its terms (Bond, Option): Valuation prices a trade and a position, MarginModel reserves collateral and
// measures risk, SettlementModel carries the class's cash timing and defaults, and Lifecycle says when an
// instrument can no longer trade. A new asset class is a new set of these four, not a new branch in four files.
//
// The Book's trade path keeps a linear / spot fast path: bookInst caches the choices it makes per fill
// (cashSettled, inverse, spot) at registration, so the hot loop pays no interface call.

// Valuation prices trades and positions of an instrument class.
type Valuation interface {
	// CashSettled reports that a trade moves its full value through cash (spot and option premium), as opposed
	// to the profit-and-loss settlement of linear and inverse contracts.
	CashSettled() bool
	// Inverse reports a contract settled in its base currency.
	Inverse() bool
	// PnL is the profit of closing a position on the long or short side whose basis is the open notional, against
	// the notional at the closing or marking price.
	PnL(long bool, basis, value dnum.Dec) dnum.Dec
	// TradeCash is the settlement-currency cash of a trade part: the cost on a cash-settled class, else the
	// realized profit, less the fee.
	TradeCash(side OrderSide, cost, realized, fee dnum.Dec) dnum.Dec
	// ValidMark reports a usable mark: positive, or zero for an option that expires worthless.
	ValidMark(p dnum.Dec) bool
}


// MarginModel reserves collateral and measures risk. Amounts are in the settlement currency; the Instrument
// wrappers convert them to the base currency.
type MarginModel interface {
	// Collateral is the amount reserved for steps (signed) at a mark; perpetualRate applies to margined contracts.
	Collateral(i Instrument, steps int64, mark, perpetualRate dnum.Dec) dnum.Dec
	// RiskGross is the exposure counted against gross caps.
	RiskGross(i Instrument, steps int64, mark dnum.Dec) dnum.Dec
	// Liquidates reports whether positions can be force-closed for margin when no rule set says otherwise.
	Liquidates() bool
	// AdmitShort gates an order that writes the instrument. Classes that cannot be written return nil.
	AdmitShort(a ShortAdmission) error
}


// SettlementModel carries the class's cash timing and the defaults a plain descriptor (no rule set) takes.
type SettlementModel interface {
	// CashDays is the settlement cycle of a trade's cash in trading days (T+N of the rule set; contracts settle
	// at once).
	CashDays(s rule.Settlement) int
	// DefaultShort and DefaultFunding are the class's behavior when the instrument has no rule set.
	DefaultShort() bool
	DefaultFunding() bool
	// Accrued is the interest a trade of steps at atMS pays (buy) or receives (sell); zero for classes without it.
	Accrued(i Instrument, cal *Calendars, steps, atMS int64) (dnum.Dec, error)
}


// Lifecycle says when an instrument can no longer trade.
type Lifecycle interface {
	// Dated reports a contract with an expiry (futures and options).
	Dated() bool
	// CheckExecution refuses execution at or after the end of the instrument's life.
	CheckExecution(i Instrument, atMS int64) error
	// Terminable reports that a terminal event (redemption, expiry close, exercise) closes the Book position and
	// the instrument accepts no new activity afterwards.
	Terminable() bool
}


// instrumentModel is the strategy set of one instrument.
type instrumentModel struct {
	Valuation
	Margin     MarginModel
	Settlement SettlementModel
	Life       Lifecycle
}


// model selects the strategy set from the instrument's valuation and terms. Every strategy is a zero-size
// value, so building the set allocates nothing.
func (i Instrument) Model() instrumentModel {
	switch i.Valuation {
	case ValuationSpot:
		life := Lifecycle(plainLife{})
		var settle SettlementModel = spotSettlement{}
		if i.Bond != nil {
			life, settle = bondLife{}, bondSettlement{}
		}
		return instrumentModel{spotValuation{}, spotMargin{}, settle, life}
	case ValuationCashOption:
		return instrumentModel{optionValuation{}, optionMargin{}, contractSettlement{}, optionLife{}}
	case ValuationInverseFuture:
		return instrumentModel{inverseValuation{}, contractMargin{}, contractSettlement{}, datedLife{}}
	case ValuationInversePerpetual:
		return instrumentModel{inverseValuation{}, contractMargin{}, perpetualSettlement{}, plainLife{}}
	case ValuationLinearFuture:
		return instrumentModel{linearValuation{}, contractMargin{}, contractSettlement{}, datedLife{}}
	case ValuationLinearPerpetual:
		return instrumentModel{linearValuation{}, contractMargin{}, perpetualSettlement{}, plainLife{}}
	}
	// an unknown valuation is refused by Instrument.Validate; the linear contract is the neutral reading
	return instrumentModel{linearValuation{}, contractMargin{}, contractSettlement{}, plainLife{}}
}


// ---- valuation ----

type linearValuation struct{}


func (linearValuation) CashSettled() bool { return false }

func (linearValuation) Inverse() bool     { return false }

func (linearValuation) PnL(long bool, basis, value dnum.Dec) dnum.Dec {
	if long {
		return value.Sub(basis)
	}
	return basis.Sub(value)
}

func (linearValuation) TradeCash(_ OrderSide, _, realized, fee dnum.Dec) dnum.Dec {
	return realized.Sub(fee)
}

func (linearValuation) ValidMark(p dnum.Dec) bool { return p.IsPositive() }


type inverseValuation struct{ linearValuation }


func (inverseValuation) Inverse() bool { return true }

func (inverseValuation) PnL(long bool, basis, value dnum.Dec) dnum.Dec {
	if long {
		return basis.Sub(value)
	}
	return value.Sub(basis)
}


type spotValuation struct{ linearValuation }


func (spotValuation) CashSettled() bool { return true }

func (spotValuation) TradeCash(side OrderSide, cost, _, fee dnum.Dec) dnum.Dec {
	if side == Buy {
		return cost.Neg().Sub(fee)
	}
	return cost.Sub(fee)
}


type optionValuation struct{ spotValuation }


func (optionValuation) ValidMark(p dnum.Dec) bool { return p.IsPositive() || p.IsZero() }


// ---- margin ----

// contractMargin reserves the margin rate of the marked notional.
type contractMargin struct{}


func (contractMargin) Collateral(i Instrument, steps int64, mark, rate dnum.Dec) dnum.Dec {
	return i.Notional(AbsSteps(steps), mark).Mul(rate)
}

func (contractMargin) RiskGross(i Instrument, steps int64, mark dnum.Dec) dnum.Dec {
	return i.Notional(AbsSteps(steps), mark)
}

func (contractMargin) Liquidates() bool                { return true }

func (contractMargin) AdmitShort(ShortAdmission) error { return nil }


// spotMargin reserves 100% notional: unleveraged inventory is never force-closed for margin.
type spotMargin struct{ contractMargin }


func (spotMargin) Collateral(i Instrument, steps int64, mark, _ dnum.Dec) dnum.Dec {
	return i.Notional(AbsSteps(steps), mark)
}

func (spotMargin) Liquidates() bool { return false }


// optionMargin reserves the premium of a long option and the stress payoff of a written one, independently of
// the perpetual margin rate. Across option contracts no payoff netting is assumed. RiskGross reports the stress
// exposure (at least the premium), so a low premium cannot bypass a gross cap.
type optionMargin struct{ spotMargin }


func (optionMargin) Collateral(i Instrument, steps int64, mark, _ dnum.Dec) dnum.Dec {
	if steps >= 0 {
		return i.Notional(steps, mark)
	}
	if !i.Option.StressBounded() {
		// No declared stress scenario: the strike notional bounds the loss of a written put and stands for a
		// written call's margin (admission uses the venue's amount or the rule set's model, never this). It is
		// never the premium alone and never zero.
		return i.Notional(AbsSteps(steps), i.Option.Strike)
	}
	bound := i.Option.Strike
	if i.Option.Right == "call" {
		bound = dnum.Max(dnum.Zero, i.Option.UnderlyingStressMax.Sub(i.Option.Strike))
	}
	return i.Notional(AbsSteps(steps), bound)
}

func (m optionMargin) RiskGross(i Instrument, steps int64, mark dnum.Dec) dnum.Dec {
	return dnum.Max(i.Notional(AbsSteps(steps), mark), m.Collateral(i, steps, mark, dnum.NewFromInt(1)))
}


// ---- settlement ----

type contractSettlement struct{}


func (contractSettlement) CashDays(rule.Settlement) int { return 0 }

func (contractSettlement) DefaultShort() bool           { return true }

func (contractSettlement) DefaultFunding() bool         { return false }

func (contractSettlement) Accrued(Instrument, *Calendars, int64, int64) (dnum.Dec, error) {
	return dnum.Zero, nil
}


// perpetualSettlement pays funding.
type perpetualSettlement struct{ contractSettlement }


func (perpetualSettlement) DefaultFunding() bool { return true }


// spotSettlement settles cash on the rule set's cycle and refuses short sales by default.
type spotSettlement struct{ contractSettlement }


func (spotSettlement) CashDays(s rule.Settlement) int { return s.CashDays }

func (spotSettlement) DefaultShort() bool             { return false }


// bondSettlement adds the interest accrued to the trade's settlement date.
type bondSettlement struct{ spotSettlement }


// Accrued is the interest a trade of steps at atMS pays (buy) or receives (sell), counted to the settlement date,
// rounded to the money scale: the Book's Trade.Accrued. It is zero for an instrument whose rules do not quote
// clean prices (settlement.accrued).
func (bondSettlement) Accrued(i Instrument, cals *Calendars, steps, atMS int64) (dnum.Dec, error) {
	return BondTradeAccrued(i, cals, steps, atMS)
}


// ---- lifecycle ----

// plainLife never ends and is not dated: spot and perpetual contracts.
type plainLife struct{}


func (plainLife) Dated() bool                            { return false }

func (plainLife) CheckExecution(Instrument, int64) error { return nil }

func (plainLife) Terminable() bool                       { return false }


// datedLife is a future: dated, closed by its terminal settlement.
type datedLife struct{ plainLife }


func (datedLife) Dated() bool      { return true }

func (datedLife) Terminable() bool { return true }


// optionLife ends at expiry.
type optionLife struct{ datedLife }


func (optionLife) CheckExecution(i Instrument, atMS int64) error {
	if i.Option == nil || atMS >= i.Option.ExpiryMS {
		return errors.New("execution: option execution at or after expiry")
	}
	return nil
}


// bondLife ends at maturity.
type bondLife struct{ plainLife }


func (bondLife) CheckExecution(i Instrument, atMS int64) error {
	if atMS >= i.Bond.MaturityAtMS() {
		return errors.New("execution: bond execution at or after maturity")
	}
	return nil
}

func (bondLife) Terminable() bool { return true }
