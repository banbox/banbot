package ledger

import (
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
)

// Multi-currency attribution of a store account.
//
// The account's settlement domain is its base currency: its cash, strategy cash, unassigned balance and
// PnL reclassification live in the account and strategy records, exactly as on a single-currency account.
// Cash in any other currency is kept per currency in the Book's checkpoint namespace (attr/<currency>):
// each strategy's cash, the unassigned balance and the reclassification bridge of that currency. For every
// currency the invariant is the same:
//
//	Σ strategy cash + unassigned − reclassification == Book cash (available + unsettled)
//
// Nothing is converted when it is booked. Valuation to the base currency happens when a snapshot is read,
// through the FXRates injected with LedgerEnv.SetFX; a rate that is not known makes the value unavailable.

// CurrencyCash is the account's cash in one currency other than the base, with its attribution.
type CurrencyCash struct {
	Currency string
	// Settled is the Book's cash of the currency (available + unsettled), the amount a venue reconciles to.
	Settled          dnum.Dec
	Unassigned       dnum.Dec
	Strategies       map[StrategyID]dnum.Dec `json:",omitempty"`
	Reclassification dnum.Dec
	// Fees and Funding are the strategies' cumulative totals charged in this currency.
	Fees    map[StrategyID]dnum.Dec `json:",omitempty"`
	Funding map[StrategyID]dnum.Dec `json:",omitempty"`
}

// StrategyReceivable is a strategy's share of cash declared for the account and not yet paid. Strategy ""
// is the unassigned share.
type StrategyReceivable struct {
	Event      string
	Instrument string
	Currency   string
	Strategy   StrategyID
	Lot        VirtualLotID `json:",omitempty"`
	Amount     dnum.Dec
}

// value resolves the FX rate of every currency the snapshot mentions and tags the instruments with it.
func (s *AccountSnapshot) Value() {
	s.Rates, s.MissingRates = nil, nil
	if s.Base == "" {
		return
	}
	need := func(currency string) {
		if currency == s.Base || currency == "" {
			return
		}
		if _, ok := s.Rates[currency]; ok {
			return
		}
		if s.Rates == nil {
			s.Rates = make(map[string]dnum.Dec)
		}
		rate, ok := dnum.Zero, false
		if s.Fx != nil {
			rate, ok = s.Fx.Rate(currency, s.Base)
		}
		if !ok || !rate.IsPositive() {
			s.Rates[currency] = dnum.Zero
			s.MissingRates = append(s.MissingRates, currency+"/"+s.Base)
			return
		}
		s.Rates[currency] = rate
	}
	tag := func(inst *Instrument) {
		need(inst.SettlementCurrency)
		inst.baseRate = s.Rates[inst.SettlementCurrency]
	}
	for n := range s.Currencies {
		need(s.Currencies[n].Currency)
	}
	for n := range s.Receivables {
		need(s.Receivables[n].Currency)
	}
	for n := range s.Lots {
		tag(&s.Lots[n].Instrument)
	}
	for n := range s.ActualPositions {
		tag(&s.ActualPositions[n].Instrument)
	}
	for n := range s.ExternalPositions {
		tag(&s.ExternalPositions[n].Instrument)
	}
	for n := range s.Orders {
		tag(&s.Orders[n].Intent.Instrument)
	}
	sort.Strings(s.MissingRates)
}

func (s AccountSnapshot) ToBase(currency string, amount dnum.Dec) dnum.Dec {
	if currency == s.Base || s.Base == "" || currency == "" {
		return amount
	}
	return amount.Mul(s.Rates[currency])
}

// Valued returns the descriptor with the snapshot's valuation context, so that its risk amounts are in the
// account's base currency. An instrument settled in another currency whose rate is unknown is refused
// with ErrValueUnavailable.
func (s AccountSnapshot) Valued(inst Instrument) (Instrument, error) {
	if s.Base == "" || inst.SettlementCurrency == s.Base {
		inst.baseRate = dnum.Zero
		return inst, nil
	}
	rate, ok := s.Rates[inst.SettlementCurrency]
	if !ok && s.Fx != nil {
		rate, ok = s.Fx.Rate(inst.SettlementCurrency, s.Base)
	}
	if !ok || !rate.IsPositive() {
		return inst, fmt.Errorf("%w: %s/%s", ErrValueUnavailable, inst.SettlementCurrency, s.Base)
	}
	inst.baseRate = rate
	return inst, nil
}

// StrategyCash is each strategy's cash valued in the base currency: its base-currency cash plus its cash
// and unpaid receivables in every other currency at the snapshot's rates. It is the cash part of a
// strategy's NAV; callers that need availability check Equity (or MissingRates) first.
func (s AccountSnapshot) StrategyCash() map[StrategyID]dnum.Dec {
	if len(s.Currencies) == 0 && len(s.Receivables) == 0 {
		return s.SyntheticStrategyCash
	}
	out := make(map[StrategyID]dnum.Dec, len(s.SyntheticStrategyCash))
	for id, cash := range s.SyntheticStrategyCash {
		out[id] = cash
	}
	for _, c := range s.Currencies {
		for id, cash := range c.Strategies {
			out[id] = out[id].Add(cash.Mul(s.Rates[c.Currency]))
		}
	}
	for _, r := range s.Receivables {
		if r.Strategy != "" {
			out[r.Strategy] = out[r.Strategy].Add(s.ToBase(r.Currency, r.Amount))
		}
	}
	return out
}

// Currency returns the snapshot's cash of one non-base currency (zero value when the account holds none).
func (s AccountSnapshot) Currency(code string) CurrencyCash {
	for _, c := range s.Currencies {
		if c.Currency == code {
			return c
		}
	}
	return CurrencyCash{Currency: code}
}
