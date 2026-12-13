package account

import (
	"errors"
	"fmt"
	"math"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/refdata"
	ormSeries "github.com/banbox/banbot/orm/series"
)

// SetBondInfo sets the source of bond terms. The default reads the bond_info series of the default series
// store; a host (or a test) with its own source replaces it. ok false means the terms were never synced.
func (l *AccountLedger) SetBondInfo(fn func(ins *orm.Instrument) (facts refdata.BondFacts, ok bool, err error)) {
	l.bondFacts = fn
}

func (l *AccountLedger) loadBondFacts(ins *orm.Instrument) (refdata.BondFacts, bool, error) {
	if l.bondFacts != nil {
		return l.bondFacts(ins)
	}
	if l.ctx == nil {
		return refdata.BondFacts{}, false, errors.New("bond terms: the ledger is not bound to a runtime context")
	}
	facts, ok, err := refdata.LoadBondFacts(l.ctx, ormSeries.SeriesStoreOf(l.Symbols), ins)
	if err != nil {
		return facts, false, err
	}
	return facts, ok, nil
}

// bondTerms builds the ledger terms of a bond from its stored facts. A bond whose terms were not synced is
// refused: its interest cannot be booked from nothing.
func (l *AccountLedger) bondTerms(ins *orm.Instrument) (*ledger.BondTerms, error) {
	facts, ok, err := l.loadBondFacts(ins)
	if err != nil {
		return nil, fmt.Errorf("bond terms: %w", err)
	}
	if !ok {
		return nil, fmt.Errorf("bond terms of %s are not stored: sync the bond_info series first", ins.Symbol)
	}
	return &ledger.BondTerms{Face: facts.Face, Coupon: facts.Coupon, Freq: facts.Freq, IssueMS: facts.IssueMS,
		MaturityMS: facts.MaturityMS, DayCount: facts.DayCount, QtyUnit: facts.QtyUnit, Zone: ins.TZ}, nil
}

// optionTerms fills the payoff identity of an option from the catalog and registers its underlying in the
// ledger (its price fixes the payoff at expiry and the short margin). The underlying is returned.
func (l *AccountLedger) optionTerms(ins *orm.Instrument, spec *ledger.InstrumentSpec) (*LedgerInst, error) {
	under := l.Symbols.UnderlyingOf(ins)
	if under == nil {
		return nil, fmt.Errorf("option underlying %q is not in the instrument catalog", ins.Rules.Underlying)
	}
	ul, err := l.Instrument(under.ID)
	if err != nil {
		return nil, fmt.Errorf("option underlying %s: %w", under.Symbol, err)
	}
	if !(ins.Strike > 0) || ins.OptType == "" || ins.Expiry <= 0 {
		return nil, fmt.Errorf("option needs a strike, a type and an expiry")
	}
	spec.Option = &ledger.EuropeanOption{UnderlyingID: ul.Id, Right: ins.OptType, Strike: dnum.NewFromFloat(ins.Strike), ExpiryMS: ins.Expiry}
	return ul, nil
}

// fixing is the emitter's price source for an instrument it did not observe: the last mark of the ledger.
func (l *AccountLedger) fixing(id string, atMS int64) (float64, bool) {
	li := l.ByID[id]
	if li == nil {
		return 0, false
	}
	p := l.markOf(li)
	return p, p > 0
}

// settleMS is the settlement time of a trade made at atMS: N trading days later when the rules settle cash on
// T+N, else atMS. It is the date accrued interest is counted to.
func (l *AccountLedger) settleMS(li *LedgerInst, atMS int64) int64 {
	n := li.Rules.Settlement().CashDays
	if n <= 0 || li.Cal == nil {
		return atMS
	}
	date, ok := li.Cal.TradingDay(atMS)
	if !ok {
		return atMS
	}
	at := atMS
	for i := 0; i < n; i++ {
		next, ok := li.Cal.NextOpen(at + 1)
		for ok {
			d, dok := li.Cal.TradingDay(next)
			if dok && d != date {
				date, at = d, next
				break
			}
			next, ok = li.Cal.NextOpen(next + 1)
		}
		if !ok {
			return atMS
		}
	}
	return at
}

// accruedOf is the accrued interest a trade of steps at atMS pays or receives, counted to its settlement date.
func (l *AccountLedger) accruedOf(li *LedgerInst, steps int64, atMS int64) (dnum.Dec, float64) {
	if li.bond == nil || atMS <= 0 {
		return dnum.Zero, 0
	}
	per, err := li.bond.AccruedPerUnit(l.settleMS(li, atMS))
	if err != nil || math.IsNaN(per) || per <= 0 {
		return dnum.Zero, 0
	}
	return dnum.NewFromFloat(per).Mul(dnum.NewFromInt(steps)).Round(li.Inst.MoneyScale), per
}

// underlyingPrice is the mark of an option's underlying, 0 when unknown.
func (l *AccountLedger) underlyingPrice(li *LedgerInst) float64 {
	if li.under == nil {
		return 0
	}
	return l.markOf(li.under)
}
