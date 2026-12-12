package execution

import (
	"github.com/banbox/banbot/execution/dnum"
)

// ShortAdmission is the input of MarginModel.AdmitShort: the order's facts and the ports the decision reads.
// The decision itself (optionMargin.AdmitShort) touches nothing but these.
type ShortAdmission struct {
	// Instrument is the descriptor bound to its rule set.
	Instrument Instrument
	// Declared is the descriptor as the order carries it (it names the rejection).
	Declared Instrument
	Steps    int64
	Price    dnum.Dec
	// Underlying reads the underlying's mark; ok is false when it is unknown.
	Underlying func() (mark dnum.Dec, ok bool)
	// Margin is the Book's short option margin for steps at price against an underlying mark.
	Margin func(steps int64, price, under dnum.Dec) (margin dnum.Dec, known bool, err error)
	// BuyingPower is the settlement cash that can fund margin; checked is false when the account holds no cash
	// record to check against.
	BuyingPower func() (power dnum.Dec, checked bool)
}

// AdmitShort gates an order that writes an option: the margin is the venue's amount, else the rule set's option
// margin model applied to the underlying's price (the Book's shortOptionMargin, so the account and the
// in-memory ledger agree). Neither is RejectNoMarginModel, an unknown underlying price
// RejectUnderlyingUnavailable, and cash that does not cover the margin net of the premium received
// RejectInsufficientFunds. A declared research stress bound is the collateral when no model exists.
func (optionMargin) AdmitShort(a ShortAdmission) error {
	bound, inst := a.Instrument, a.Declared
	if inst.Option == nil {
		return nil
	}
	reject := func(code string) error { return &OrderRejection{Instrument: inst.ID, Code: code} }
	if bound.Rules == nil {
		if inst.Option.StressBounded() {
			return nil // a declared research stress bound is the collateral (Instrument.Collateral)
		}
		return reject(RejectNoMarginModel)
	}
	m := bound.Rules.Margin()
	venueAmount := m.Mode != "cash" && (m.AmountShort > 0 || m.Amount > 0)
	if !venueAmount && !m.Option.Known() {
		if inst.Option.StressBounded() {
			return nil
		}
		return reject(RejectNoMarginModel)
	}
	under := dnum.Zero
	if !venueAmount {
		var ok bool
		if under, ok = a.Underlying(); !ok {
			return reject(RejectUnderlyingUnavailable)
		}
	}
	margin, known, err := a.Margin(a.Steps, a.Price, under)
	if err != nil {
		return err
	}
	if !known {
		return reject(RejectNoMarginModel)
	}
	premium := bound.Notional(a.Steps, a.Price)
	need := dnum.Max(margin.Sub(premium), dnum.Zero)
	if power, checked := a.BuyingPower(); checked && need.GreaterThan(power) {
		return reject(RejectInsufficientFunds)
	}
	return nil
}
