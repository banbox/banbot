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

// TerminalSettlement is an explicit permanent cash close, never a trade quote.
// CashValue is nonnegative per base unit, including zero bankruptcy recovery.
type TerminalSettlement struct {
	Source, SourceVersion                  string
	Instrument                             ledger.Instrument
	CashValue                              dnum.Dec
	EventMS, PublishedMS, ReceivedMS, AtMS int64
}

func (e TerminalSettlement) Validate() error {
	if err := e.Instrument.Validate(); err != nil {
		return err
	}
	if !ledger.CanonicalID(e.Source) || !ledger.CanonicalID(e.SourceVersion) || e.Instrument.IsOption() || e.CashValue.IsNegative() || e.EventMS <= 0 || e.PublishedMS < e.EventMS || e.ReceivedMS < e.PublishedMS || e.AtMS < e.ReceivedMS {
		return errors.New("execution: terminal settlement requires nonnegative cash value and observable publication/receipt chronology")
	}
	return nil
}

func (e TerminalSettlement) Identity() (string, string) {
	key, _ := ledger.Payload(struct {
		ID       string
		Terminal bool
	}{e.Instrument.ID, true})
	h := sha256.Sum256([]byte(key))
	// A later retry's processing clock is not part of semantic identity.
	body, _ := ledger.Payload(struct {
		Source, SourceVersion string
		Instrument            ledger.Instrument
		CashValue             dnum.Dec
		EventMS, PublishedMS  int64
	}{e.Source, e.SourceVersion, e.Instrument, e.CashValue, e.EventMS, e.PublishedMS})
	return "terminal-settlement:" + hex.EncodeToString(h[:]), body
}

// TerminalSettled checks durable semantic settlement identity, including cold
// memory history. It does not infer settlement from an elapsed wall clock.
func (s *Store) TerminalSettled(ctx context.Context, instrument ledger.Instrument) (bool, error) {
	id, _ := (TerminalSettlement{Instrument: instrument}).Identity()
	return s.settledEvent(ctx, id, "TerminalSettlement", "terminal instrument", instrument)
}

// settledEvent reports whether the settlement event id is durably recorded for
// the same instrument descriptor; what names the family in error messages.
func (s *Store) settledEvent(ctx context.Context, id, wantKind, what string, instrument ledger.Instrument) (bool, error) {
	if err := instrument.Validate(); err != nil {
		return false, err
	}
	settled := false
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		kind, body, err := tx.Repo.Event(id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if kind != wantKind {
			return errors.New("execution: conflicting " + what + " settlement identity")
		}
		var old struct{ Instrument ledger.Instrument }
		if err := json.Unmarshal([]byte(body), &old); err != nil {
			return err
		}
		a, _ := ledger.Payload(old.Instrument)
		b, _ := ledger.Payload(instrument)
		if a != b {
			return errors.New("execution: settled " + what + " descriptor changed")
		}
		settled = true
		return nil
	})
	return settled, err
}

// settleLeg closes one virtual or external lot at payoff and persists it. It
// returns the realized PnL; the cash booked and ledgered is the notional amount
// for options (cashIsRealized=false) or the realized PnL for terminal settlement.
func (s *Store) settleLeg(tx *StoreTxn, id string, atMS int64, kind string, internal bool, lot *ledger.VirtualLot, instrument ledger.Instrument, currency string, payoff dnum.Dec, cashIsRealized bool) (dnum.Dec, error) {
	steps := lot.SignedSteps
	if steps == 0 {
		return dnum.Zero, nil
	}
	amount := instrument.Notional(steps, payoff)
	side := ledger.Sell
	if steps < 0 {
		side = ledger.Buy
	}
	realized, err := ledger.UpdateLot(lot, side, ledger.ExitIntent, ledger.AbsSteps(steps), amount.Abs(), dnum.Zero)
	if err != nil {
		return dnum.Zero, err
	}
	if internal {
		if err := s.WriteLot(tx, *lot); err != nil {
			return dnum.Zero, err
		}
	} else {
		b, err := ledger.Payload(lot)
		if err != nil {
			return dnum.Zero, err
		}
		if err := tx.Repo.PutExternalPosition(lot.Instrument.ID, lot.SignedSteps, b); err != nil {
			return dnum.Zero, err
		}
	}
	cash := amount
	if cashIsRealized {
		cash = realized
	}
	if err := s.addCashIn(tx, currency, lot.Strategy, cash); err != nil {
		return dnum.Zero, err
	}
	return realized, s.Ledger(tx, ledger.LedgerEntry{EventID: id, Kind: kind, Strategy: lot.Strategy, Lot: lot.ID, QuantityDelta: -steps, CashDelta: cash, RealizedPnL: realized, AtMS: atMS})
}

func (s *Store) rejectTerminalInstrument(tx *StoreTxn, instrument ledger.Instrument) error {

	id, _ := (TerminalSettlement{Instrument: instrument}).Identity()
	_, _, err := tx.Repo.Event(id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("execution: a settled terminal instrument cannot accept new position activity")
}

// ApplyTerminalSettlement closes all attributed and actual positions atomically,
// including worthless contracts. Unresolved orders prevent settlement: a
// later fill must not silently resurrect an terminal position.
func (s *Store) ApplyTerminalSettlement(ctx context.Context, event TerminalSettlement) (bool, error) {
	if err := event.Validate(); err != nil {
		return false, err
	}
	id, _ := event.Identity()
	body, _ := ledger.Payload(event)
	applied := false
	currency := event.Instrument.SettlementCurrency
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		fresh, err := s.recordTerminalEvent(tx, event, id, body)
		if err != nil || !fresh {
			return err
		}
		// Unsent intents only remain executable while both plan and intent are valid.
		// Submitted orders are checked independently below, even after plan expiry.
		planBody, planErr := tx.Repo.LatestPlan()
		if planErr != nil && !errors.Is(planErr, sql.ErrNoRows) {
			return planErr
		}
		if planErr == nil {
			var plan ledger.Plan
			if err := json.Unmarshal([]byte(planBody), &plan); err != nil {
				return err
			}
			for _, declared := range append(plan.Intents, plan.CarriedIntents...) {
				if declared.Instrument != event.Instrument.ID {
					continue
				}
				currentBody, err := tx.Repo.IntentRuntime(string(declared.ID))
				if err != nil {
					return err
				}
				var current ledger.EligibleIntent
				if err := json.Unmarshal([]byte(currentBody), &current); err != nil {
					return err
				}
				filled, err := tx.Repo.IntentFilled(string(declared.ID))
				if err != nil {
					return err
				}
				if plan.ExpiresMS > event.AtMS && filled < current.QuantitySteps && current.State != ledger.Canceled && current.State != ledger.Expired && (current.Conditions.ExpiresAtMS == 0 || current.Conditions.ExpiresAtMS > event.AtMS) {
					return errors.New("execution: pending terminal intent blocks settlement")
				}
			}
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
				return errors.New("execution: pending or uncertain terminal instrument order blocks terminal settlement")
			}
		}
		lots, external, actual, err := s.settlementBook(tx, event.Instrument, "terminal")
		if err != nil {
			return err
		}
		payoff := event.CashValue
		realizedTotal := dnum.Zero
		settle := func(lot *ledger.VirtualLot, kind string) error {
			realized, err := s.settleLeg(tx, id, event.AtMS, kind, kind == "TerminalSettlement", lot, event.Instrument, currency, payoff, true)
			realizedTotal = realizedTotal.Add(realized)
			return err
		}
		for _, lot := range lots {
			if lot.Instrument.ID == event.Instrument.ID {
				if err := settle(&lot, "TerminalSettlement"); err != nil {
					return err
				}
			}
		}
		for _, lot := range external {
			if lot.Instrument.ID == event.Instrument.ID {
				if err := settle(&lot, "ExternalTerminalSettlement"); err != nil {
					return err
				}
			}
		}
		steps := actual.SignedSteps
		amount := event.Instrument.Notional(steps, payoff)
		realized := dnum.Zero
		if actual.Sides != nil {
			// two-sided: both directions are cashed out by the Book, then restated (to nothing) by writeActual
			if realized, err = s.bookTerminal(tx, event.Instrument, payoff, event.AtMS); err != nil {
				return err
			}
			actual.RealizedPnL = actual.RealizedPnL.Add(realized)
		} else if steps != 0 {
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
		// Internal crosses can leave attributed and actual cost bases different.
		// Closing them must release the same cash bridge as an exchange fill.
		if err := s.reclassifyIn(tx, currency, id, realizedTotal.Sub(realized), event.AtMS); err != nil {
			return err
		}
		if err := s.Ledger(tx, ledger.LedgerEntry{EventID: id, Kind: "RealAccountTerminalSettlement", QuantityDelta: -steps, CashDelta: realized, RealizedPnL: realized, AtMS: event.AtMS}); err != nil {
			return err
		}
		if err := s.commitEventCash(tx, id, currency, realized, nil); err != nil {
			return err
		}
		applied = true
		return nil
	})
	return applied, err
}

func TerminalID(i ledger.Instrument) string {
	id, _ := (TerminalSettlement{Instrument: i}).Identity()
	return id
}

func (s *Store) PositionSettled(ctx context.Context, i ledger.Instrument) (bool, error) {
	done, err := s.TerminalSettled(ctx, i)
	if err != nil || done {
		return done, err
	}
	if done, err = s.OptionSettled(ctx, i); err != nil || done {
		return done, err
	}
	err = s.Commit(ctx, func(tx *StoreTxn) error {
		var err error
		done, err = s.bookClosed(tx, i)
		return err
	})
	return done, err
}

func (s *Store) recordTerminalEvent(tx *StoreTxn, e TerminalSettlement, id, body string) (bool, error) {
	kind, previous, err := tx.Repo.Event(id)
	if errors.Is(err, sql.ErrNoRows) {
		return s.RecordEvent(tx, id, "TerminalSettlement", body)
	}
	if err != nil {
		return false, err
	}
	var old TerminalSettlement
	if err := json.Unmarshal([]byte(previous), &old); err != nil {
		return false, err
	}
	_, a := old.Identity()
	_, b := e.Identity()
	if kind != "TerminalSettlement" || a != b {
		return false, errors.New("execution: conflicting terminal settlement retry")
	}
	return false, nil
}

// settlementBook loads the attributed and external lots plus the actual position
// of an instrument and checks they share one descriptor revision and reconcile;
// what names the settlement family in error messages.
func (s *Store) settlementBook(tx *StoreTxn, instrument ledger.Instrument, what string) (lots, external []ledger.VirtualLot, actual ledger.VirtualLot, err error) {
	if lots, err = decodeLots(tx.Repo.ActiveLots()); err != nil {
		return
	}
	if external, err = decodeLots(tx.Repo.ExternalPositions()); err != nil {
		return
	}
	if actual, err = s.ActualPosition(tx, instrument); err != nil {
		return
	}
	units, _ := ledger.Payload(instrument)
	var net int64
	for _, lot := range append(append([]ledger.VirtualLot(nil), lots...), external...) {
		if lot.Instrument.ID != instrument.ID {
			continue
		}
		other, _ := ledger.Payload(lot.Instrument)
		if other != units {
			return nil, nil, actual, errors.New("execution: " + what + " instrument revision mismatch")
		}
		if net, err = ledger.CheckedSteps(net, lot.SignedSteps); err != nil {
			return nil, nil, actual, err
		}
	}
	if net != actual.SignedSteps {
		return nil, nil, actual, errors.New("execution: " + what + " actual/attributed quantities do not reconcile")
	}
	return
}
