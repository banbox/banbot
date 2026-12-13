package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// OptionExpiry carries the exact-expiry fixing and its publication cutoff.
// AtMS is receipt/processing time, never substituted for the source fixing.
// Settlement IDs derive from contract and expiry, not a caller's message ID.
type OptionExpiry struct {
	Instrument  ledger.Instrument
	Fixing      dnum.Dec
	FixingAtMS  int64
	PublishedMS int64
	AtMS        int64
}

func (e OptionExpiry) Validate() error {
	if err := e.Instrument.Validate(); err != nil {
		return err
	}
	if !e.Instrument.IsOption() || e.Fixing.IsNegative() || e.FixingAtMS != e.Instrument.Option.ExpiryMS || e.PublishedMS < e.FixingAtMS || e.AtMS < e.PublishedMS {
		return errors.New("execution: expiry requires a published exact-expiry nonnegative fixing")
	}
	if e.Instrument.Option.StressBounded() && e.Fixing.GreaterThan(e.Instrument.Option.UnderlyingStressMax) {
		return errors.New("execution: fixing exceeds declared research stress scenario bound")
	}
	return nil
}

func (e OptionExpiry) Identity() (string, string) {
	key, _ := ledger.Payload(struct {
		ID       string
		ExpiryMS int64
	}{e.Instrument.ID, e.Instrument.Option.ExpiryMS})
	h := sha256.Sum256([]byte(key))
	// A later retry's processing clock is not part of semantic identity.
	body, _ := ledger.Payload(struct {
		Instrument              ledger.Instrument
		Fixing                  dnum.Dec
		FixingAtMS, PublishedMS int64
	}{e.Instrument, e.Fixing, e.FixingAtMS, e.PublishedMS})
	return "option-expiry:" + hex.EncodeToString(h[:]), body
}

// OptionSettled checks durable semantic settlement identity, including cold
// memory history. It does not infer settlement from an elapsed wall clock.
func (s *Store) OptionSettled(ctx context.Context, instrument ledger.Instrument) (bool, error) {
	if !instrument.IsOption() {
		return false, nil
	}
	if err := instrument.Validate(); err != nil {
		return false, err
	}
	id, _ := (OptionExpiry{Instrument: instrument}).Identity()
	settled := false
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		kind, body, err := tx.Repo.Event(id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if kind != "OptionExpiry" {
			return errors.New("execution: conflicting option settlement identity")
		}
		var old struct{ Instrument ledger.Instrument }
		if err := json.Unmarshal([]byte(body), &old); err != nil {
			return err
		}
		a, _ := ledger.Payload(old.Instrument)
		b, _ := ledger.Payload(instrument)
		if a != b {
			return errors.New("execution: settled option descriptor changed")
		}
		settled = true
		return nil
	})
	return settled, err
}

func (s *Store) rejectSettledOption(tx *StoreTxn, instrument ledger.Instrument) error {
	if err := s.rejectTerminalInstrument(tx, instrument); err != nil {
		return err
	}
	if err := s.rejectBookClosed(tx, instrument); err != nil {
		return err
	}
	if !instrument.IsOption() {
		return nil
	}
	id, _ := (OptionExpiry{Instrument: instrument}).Identity()
	_, _, err := tx.Repo.Event(id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("execution: a settled option cannot accept new position activity")
}

// decodeLots decodes the payloads of a repository lot or position listing.
func decodeLots(bodies []string, err error) ([]ledger.VirtualLot, error) {
	if err != nil {
		return nil, err
	}
	lots := make([]ledger.VirtualLot, 0, len(bodies))
	for _, body := range bodies {
		var lot ledger.VirtualLot
		if err := json.Unmarshal([]byte(body), &lot); err != nil {
			return nil, err
		}
		lots = append(lots, lot)
	}
	return lots, nil
}

// ApplyOptionExpiry closes all attributed and actual positions atomically,
// including worthless contracts. Unresolved orders prevent settlement: a
// later fill must not silently resurrect an expired position.
func (s *Store) ApplyOptionExpiry(ctx context.Context, event OptionExpiry) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	id, body := event.Identity()
	applied := false
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		fresh, err := s.RecordEvent(tx, id, "OptionExpiry", body)
		if err != nil || !fresh {
			return err
		}
		ids, err := tx.Repo.ActiveOrderIDs()
		if err != nil {
			return err
		}
		for _, orderID := range ids {
			order, err := s.ReadOrder(ctx, tx, orderID)
			if err != nil {
				return err
			}
			if order.Intent.Instrument.ID == event.Instrument.ID {
				return errors.New("execution: pending or uncertain option order blocks expiry")
			}
		}
		lots, err := decodeLots(tx.Repo.ActiveLots())
		if err != nil {
			return err
		}
		external, err := decodeLots(tx.Repo.ExternalPositions())
		if err != nil {
			return err
		}
		actual, err := s.ActualPosition(tx, event.Instrument)
		if err != nil {
			return err
		}
		units, _ := ledger.Payload(event.Instrument)
		var net int64
		for _, lot := range append(append([]ledger.VirtualLot(nil), lots...), external...) {
			if lot.Instrument.ID != event.Instrument.ID {
				continue
			}
			other, _ := ledger.Payload(lot.Instrument)
			if other != units {
				return errors.New("execution: expiry instrument revision mismatch")
			}
			net, err = ledger.CheckedSteps(net, lot.SignedSteps)
			if err != nil {
				return err
			}
		}
		if net != actual.SignedSteps {
			return errors.New("execution: expiry actual/attributed quantities do not reconcile")
		}
		payoff := event.Instrument.OptionPayoff(event.Fixing)
		settle := func(lot *ledger.VirtualLot, kind string) error {
			steps := lot.SignedSteps
			if steps == 0 {
				return nil
			}
			amount := event.Instrument.Notional(steps, payoff)
			side := ledger.Sell
			if steps < 0 {
				side = ledger.Buy
			}
			realized, err := ledger.UpdateLot(lot, side, ledger.ExitIntent, ledger.AbsSteps(steps), amount.Abs(), dnum.Zero)
			if err != nil {
				return err
			}
			if kind == "OptionExpiry" {
				if err := s.WriteLot(tx, *lot); err != nil {
					return err
				}
			} else {
				b, err := ledger.Payload(lot)
				if err != nil {
					return err
				}
				if err := tx.Repo.PutExternalPosition(lot.Instrument.ID, lot.SignedSteps, b); err != nil {
					return err
				}
			}
			if err := s.addCashIn(tx, event.Instrument.SettlementCurrency, lot.Strategy, amount); err != nil {
				return err
			}
			return s.Ledger(tx, ledger.LedgerEntry{EventID: id, Kind: kind, Strategy: lot.Strategy, Lot: lot.ID, QuantityDelta: -steps, CashDelta: amount, RealizedPnL: realized, AtMS: event.AtMS})
		}
		for _, lot := range lots {
			if lot.Instrument.ID == event.Instrument.ID {
				if err := settle(&lot, "OptionExpiry"); err != nil {
					return err
				}
			}
		}
		for _, lot := range external {
			if lot.Instrument.ID == event.Instrument.ID {
				if err := settle(&lot, "ExternalOptionExpiry"); err != nil {
					return err
				}
			}
		}
		steps := actual.SignedSteps
		amount := event.Instrument.Notional(steps, payoff)
		realized := dnum.Zero
		if steps != 0 {
			side := ledger.Sell
			if steps < 0 {
				side = ledger.Buy
			}
			realized, err = ledger.UpdateLot(&actual, side, ledger.ExitIntent, ledger.AbsSteps(steps), amount.Abs(), dnum.Zero)
			if err != nil {
				return err
			}
		}
		if err := s.WriteActual(tx, actual); err != nil {
			return err
		}
		if err := s.Ledger(tx, ledger.LedgerEntry{EventID: id, Kind: "RealAccountOptionExpiry", QuantityDelta: -steps, CashDelta: amount, RealizedPnL: realized, AtMS: event.AtMS}); err != nil {
			return err
		}
		if err := s.commitEventCash(tx, id, event.Instrument.SettlementCurrency, amount, nil); err != nil {
			return err
		}
		applied = true
		return nil
	})
	return applied, err
}
