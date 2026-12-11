package execution

import (
	"encoding/json"
	"errors"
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
// through the FXRates injected with SetFXRates; a rate that is not known makes the value unavailable.

// SetFXRates injects the rates that value other currencies in the account's base currency (the settlement
// domain). Without them an account holding another currency has no base-currency value.
func (s *Store) SetFXRates(fx FXRates) {
	s.boundMu.Lock()
	s.fx = fx
	s.boundMu.Unlock()
}

func (s *Store) fxRates() FXRates {
	s.boundMu.RLock()
	defer s.boundMu.RUnlock()
	return s.fx
}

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

type currencyAttribution struct {
	Currency         string
	Unassigned       dnum.Dec
	Reclassification dnum.Dec
	Strategies       map[StrategyID]dnum.Dec `json:",omitempty"`
	Fees             map[StrategyID]dnum.Dec `json:",omitempty"`
	Funding          map[StrategyID]dnum.Dec `json:",omitempty"`
}

const (
	attrPrefix       = "attr/"
	receivablePrefix = "rcvattr/"
)

func (s *Store) readAttribution(tx *storeTxn, currency string) (*currencyAttribution, error) {
	if !canonicalID(currency) {
		return nil, errors.New("execution: cash needs a currency")
	}
	record := &currencyAttribution{Currency: currency}
	k := &storeBookBackend{s: s, tx: tx}
	if _, err := k.read(attrPrefix+currency, record); err != nil {
		return nil, err
	}
	return record, nil
}

func (s *Store) writeAttribution(tx *storeTxn, record *currencyAttribution) error {
	s.extras.Store(extrasPresent)
	return (&storeBookBackend{s: s, tx: tx}).write(attrPrefix+record.Currency, record)
}

func addTo(m *map[StrategyID]dnum.Dec, strategy StrategyID, amount dnum.Dec) {
	if amount.IsZero() {
		return
	}
	if *m == nil {
		*m = make(map[StrategyID]dnum.Dec)
	}
	(*m)[strategy] = (*m)[strategy].Add(amount)
}

// addCashIn credits a strategy's cash (or the unassigned balance for strategy "") in a currency.
func (s *Store) addCashIn(tx *storeTxn, currency string, strategy StrategyID, amount dnum.Dec) error {
	if currency == s.key.SettlementDomain {
		return s.addCash(tx, strategy, amount)
	}
	if amount.IsZero() {
		return nil
	}
	record, err := s.readAttribution(tx, currency)
	if err != nil {
		return err
	}
	if strategy == "" {
		record.Unassigned = record.Unassigned.Add(amount)
	} else {
		addTo(&record.Strategies, strategy, amount)
	}
	return s.writeAttribution(tx, record)
}

func (s *Store) addStrategyTotalsIn(tx *storeTxn, currency string, strategy StrategyID, fee, funding dnum.Dec) error {
	if currency == s.key.SettlementDomain {
		return s.addStrategyTotals(tx, strategy, fee, funding)
	}
	if strategy == "" || fee.IsZero() && funding.IsZero() {
		return nil
	}
	record, err := s.readAttribution(tx, currency)
	if err != nil {
		return err
	}
	addTo(&record.Fees, strategy, fee)
	addTo(&record.Funding, strategy, funding)
	return s.writeAttribution(tx, record)
}

func (s *Store) reclassifyIn(tx *storeTxn, currency, eventID string, amount dnum.Dec, atMS int64) error {
	if currency == s.key.SettlementDomain {
		return s.reclassify(tx, eventID, amount, atMS)
	}
	if amount.IsZero() {
		return nil
	}
	record, err := s.readAttribution(tx, currency)
	if err != nil {
		return err
	}
	record.Reclassification = record.Reclassification.Add(amount)
	if err := s.writeAttribution(tx, record); err != nil {
		return err
	}
	return s.ledger(tx, LedgerEntry{EventID: eventID, Kind: "PnLReclassification", RealizedPnL: amount, AtMS: atMS})
}

// commitEventCash closes a store event whose account cash changed by delta in currency: the account cash
// record for the settlement domain, the Book's cash for any other currency. Either way the Book's cash of
// that currency ends equal to the attributed cash.
func (s *Store) commitEventCash(tx *storeTxn, eventID, currency string, delta dnum.Dec, freeze *bool) error {
	if currency == s.key.SettlementDomain || currency == "" {
		return s.commitAccountEvent(tx, eventID, delta, freeze)
	}
	if err := s.commitAccountEvent(tx, eventID, dnum.Zero, freeze); err != nil {
		return err
	}
	return s.bookSyncCashIn(tx, currency, delta)
}

// bookSyncCashIn posts to the Book the part of an event's cash change in a non-domain currency that a
// detailed trade or ledger event has not posted already.
func (s *Store) bookSyncCashIn(tx *storeTxn, currency string, delta dnum.Dec) error {
	rest := delta.Sub(tx.bookCashFx[currency])
	delete(tx.bookCashFx, currency)
	if rest.IsZero() {
		return nil
	}
	b := s.txBook(tx)
	b.begin(tx.event, tx.eventKind, tx.eventAt)
	if _, _, err := b.credit(currency, rest, 0, ""); err != nil {
		b.rollback()
		return err
	}
	b.emit(BookEntry{Currency: currency, Cash: rest})
	b.commit()
	return s.bookFlush(tx)
}

func (tx *storeTxn) postedBookCash(domain, currency string, amount dnum.Dec) {
	if currency == domain {
		tx.bookCash = tx.bookCash.Add(amount)
		return
	}
	if amount.IsZero() {
		return
	}
	if tx.bookCashFx == nil {
		tx.bookCashFx = make(map[string]dnum.Dec)
	}
	tx.bookCashFx[currency] = tx.bookCashFx[currency].Add(amount)
}

// extras: whether the store holds per-currency attribution or receivable records at all, so that the
// snapshot of a single-currency account does not scan for them.
const (
	extrasUnknown int32 = iota
	extrasAbsent
	extrasPresent
)

// snapshotCurrencies completes a snapshot with the other currencies, the unpaid receivables and the
// valuation context (FX rates to the base currency) of every instrument it mentions.
func (s *Store) snapshotCurrencies(tx *storeTxn, snapshot *AccountSnapshot) error {
	snapshot.Base, snapshot.fx = s.key.SettlementDomain, s.fxRates()
	if s.extras.Load() != extrasAbsent {
		k := &storeBookBackend{s: s, tx: tx}
		found := false
		if err := k.page(attrPrefix, func(body string) error {
			var record currencyAttribution
			if err := json.Unmarshal([]byte(body), &record); err != nil {
				return err
			}
			found = true
			cash, err := k.loadCash(record.Currency)
			if err != nil {
				return err
			}
			entry := CurrencyCash{Currency: record.Currency, Unassigned: record.Unassigned, Strategies: record.Strategies,
				Reclassification: record.Reclassification, Fees: record.Fees, Funding: record.Funding}
			if cash != nil {
				entry.Settled = cash.Total()
			}
			snapshot.Currencies = append(snapshot.Currencies, entry)
			return nil
		}); err != nil {
			return err
		}
		if err := k.page(receivablePrefix, func(body string) error {
			var record receivableShares
			if err := json.Unmarshal([]byte(body), &record); err != nil {
				return err
			}
			found = true
			if record.Paid {
				return nil
			}
			for _, share := range record.Shares {
				if !share.Amount.IsZero() {
					snapshot.Receivables = append(snapshot.Receivables, StrategyReceivable{Event: record.Event, Instrument: record.Instrument,
						Currency: record.Currency, Strategy: share.Strategy, Lot: share.Lot, Amount: share.Amount})
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if !found {
			s.extras.CompareAndSwap(extrasUnknown, extrasAbsent)
		}
	}
	snapshot.value()
	return nil
}

// value resolves the FX rate of every currency the snapshot mentions and tags the instruments with it.
func (s *AccountSnapshot) value() {
	s.rates, s.MissingRates = nil, nil
	if s.Base == "" {
		return
	}
	need := func(currency string) {
		if currency == s.Base || currency == "" {
			return
		}
		if _, ok := s.rates[currency]; ok {
			return
		}
		if s.rates == nil {
			s.rates = make(map[string]dnum.Dec)
		}
		rate, ok := dnum.Zero, false
		if s.fx != nil {
			rate, ok = s.fx.Rate(currency, s.Base)
		}
		if !ok || !rate.IsPositive() {
			s.rates[currency] = dnum.Zero
			s.MissingRates = append(s.MissingRates, currency+"/"+s.Base)
			return
		}
		s.rates[currency] = rate
	}
	tag := func(inst *Instrument) {
		need(inst.SettlementCurrency)
		inst.baseRate = s.rates[inst.SettlementCurrency]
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

func (s AccountSnapshot) toBase(currency string, amount dnum.Dec) dnum.Dec {
	if currency == s.Base || s.Base == "" || currency == "" {
		return amount
	}
	return amount.Mul(s.rates[currency])
}

// Valued returns the descriptor with the snapshot's valuation context, so that its risk amounts are in the
// account's base currency. An instrument settled in another currency whose rate is unknown is refused
// with ErrValueUnavailable.
func (s AccountSnapshot) Valued(inst Instrument) (Instrument, error) {
	if s.Base == "" || inst.SettlementCurrency == s.Base {
		inst.baseRate = dnum.Zero
		return inst, nil
	}
	rate, ok := s.rates[inst.SettlementCurrency]
	if !ok && s.fx != nil {
		rate, ok = s.fx.Rate(inst.SettlementCurrency, s.Base)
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
			out[id] = out[id].Add(cash.Mul(s.rates[c.Currency]))
		}
	}
	for _, r := range s.Receivables {
		if r.Strategy != "" {
			out[r.Strategy] = out[r.Strategy].Add(s.toBase(r.Currency, r.Amount))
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
