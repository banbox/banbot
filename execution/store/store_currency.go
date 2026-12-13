package store

import (
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

type currencyAttribution struct {
	Currency         string
	Unassigned       dnum.Dec
	Reclassification dnum.Dec
	Strategies       map[ledger.StrategyID]dnum.Dec `json:",omitempty"`
	Fees             map[ledger.StrategyID]dnum.Dec `json:",omitempty"`
	Funding          map[ledger.StrategyID]dnum.Dec `json:",omitempty"`
}

const (
	attrPrefix       = "attr/"
	receivablePrefix = "rcvattr/"
)

func (s *Store) readAttribution(tx *StoreTxn, currency string) (*currencyAttribution, error) {
	if !ledger.CanonicalID(currency) {
		return nil, errors.New("execution: cash needs a currency")
	}
	record := &currencyAttribution{Currency: currency}
	k := &storeBookBackend{s: s, tx: tx}
	if _, err := k.read(attrPrefix+currency, record); err != nil {
		return nil, err
	}
	return record, nil
}

func (s *Store) writeAttribution(tx *StoreTxn, record *currencyAttribution) error {
	s.extras.Store(extrasPresent)
	return (&storeBookBackend{s: s, tx: tx}).write(attrPrefix+record.Currency, record)
}

func addTo(m *map[ledger.StrategyID]dnum.Dec, strategy ledger.StrategyID, amount dnum.Dec) {
	if amount.IsZero() {
		return
	}
	if *m == nil {
		*m = make(map[ledger.StrategyID]dnum.Dec)
	}
	(*m)[strategy] = (*m)[strategy].Add(amount)
}

// addCashIn credits a strategy's cash (or the unassigned balance for strategy "") in a currency.
func (s *Store) addCashIn(tx *StoreTxn, currency string, strategy ledger.StrategyID, amount dnum.Dec) error {
	if currency == s.Key.SettlementDomain {
		return s.AddCash(tx, strategy, amount)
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

func (s *Store) addStrategyTotalsIn(tx *StoreTxn, currency string, strategy ledger.StrategyID, fee, funding dnum.Dec) error {
	if currency == s.Key.SettlementDomain {
		return s.AddStrategyTotals(tx, strategy, fee, funding)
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

func (s *Store) reclassifyIn(tx *StoreTxn, currency, eventID string, amount dnum.Dec, atMS int64) error {
	if currency == s.Key.SettlementDomain {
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
	return s.Ledger(tx, ledger.LedgerEntry{EventID: eventID, Kind: "PnLReclassification", RealizedPnL: amount, AtMS: atMS})
}

// commitEventCash closes a store event whose account cash changed by delta in currency: the account cash
// record for the settlement domain, the Book's cash for any other currency. Either way the Book's cash of
// that currency ends equal to the attributed cash.
func (s *Store) commitEventCash(tx *StoreTxn, eventID, currency string, delta dnum.Dec, freeze *bool) error {
	if currency == s.Key.SettlementDomain || currency == "" {
		return s.CommitAccountEvent(tx, eventID, delta, freeze)
	}
	if err := s.CommitAccountEvent(tx, eventID, dnum.Zero, freeze); err != nil {
		return err
	}
	return s.bookSyncCashIn(tx, currency, delta)
}

// bookSyncCashIn posts to the Book the part of an event's cash change in a non-domain currency that a
// detailed trade or ledger event has not posted already.
func (s *Store) bookSyncCashIn(tx *StoreTxn, currency string, delta dnum.Dec) error {
	rest := delta.Sub(tx.bk.cashFx[currency])
	delete(tx.bk.cashFx, currency)
	if rest.IsZero() {
		return nil
	}
	b := s.txBook(tx)
	b.Begin(tx.bk.event, tx.bk.eventKind, tx.bk.eventAt)
	if _, _, err := b.Credit(currency, rest, 0, ""); err != nil {
		b.Rollback()
		return err
	}
	b.Emit(ledger.BookEntry{Currency: currency, Cash: rest})
	b.Commit()
	return s.bookFlush(tx)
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
func (s *Store) snapshotCurrencies(tx *StoreTxn, snapshot *ledger.AccountSnapshot) error {
	snapshot.Base, snapshot.Fx = s.Key.SettlementDomain, s.Env().FX()
	if s.extras.Load() != extrasAbsent {
		k := &storeBookBackend{s: s, tx: tx}
		found := false
		if err := k.page(attrPrefix, func(body string) error {
			var record currencyAttribution
			if err := json.Unmarshal([]byte(body), &record); err != nil {
				return err
			}
			found = true
			cash, err := k.LoadCash(record.Currency)
			if err != nil {
				return err
			}
			entry := ledger.CurrencyCash{Currency: record.Currency, Unassigned: record.Unassigned, Strategies: record.Strategies,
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
					snapshot.Receivables = append(snapshot.Receivables, ledger.StrategyReceivable{Event: record.Event, Instrument: record.Instrument,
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
	snapshot.Value()
	return nil
}
