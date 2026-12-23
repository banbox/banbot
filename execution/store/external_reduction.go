package store

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// ExternalReductionKind is the event (and posting) kind of the operator-confirmed netting of exchange-proven
// external fills against strategy lots.
const ExternalReductionKind = "ExternalReduction"

// ExternalReductionLot is what one lot gave up to external fills. Notional is the value of the removed quantity
// at the external fills' average price; Before and After are signed lot steps.
type ExternalReductionLot struct {
	Strategy                            ledger.StrategyID
	Lot                                 ledger.VirtualLotID
	Before, After                       int64
	Notional, RealizedPnL, Fee, Funding dnum.Dec
}

// ExternalReduction is the payload of an ExternalReductionKind event.
type ExternalReduction struct {
	Instrument ledger.Instrument
	Lots       []ExternalReductionLot
	AtMS       int64
	// FillAtMS and VenueOrderIDs are the time of the last external fill that closed and the exchange ids of the
	// orders those fills belong to; AtMS is when the alignment booked them.
	FillAtMS      int64    `json:",omitempty"`
	VenueOrderIDs []string `json:",omitempty"`
}

// ExternalSource names the venue orders whose fills an external reduction nets (zero when unknown).
type ExternalSource struct {
	FillAtMS int64
	OrderIDs []string
}

// UnexplainedExternalError reports external inventory that does not merely reduce strategy lots: it opens or adds
// to a position no strategy asked for, so only the user can decide what it is.
type UnexplainedExternalError struct {
	Instrument string
	Steps      int64 // signed quantity that cannot be netted against lots
}

func (e *UnexplainedExternalError) Error() string {
	return fmt.Sprintf("execution: external inventory of %s (%d steps) does not only reduce strategy positions", e.Instrument, e.Steps)
}

// ReduceLotsByExternal nets the quarantined external book of one instrument against the opposite strategy lots
// (strategy, lot order). The account's cash and actual position are unchanged: the external fills already booked
// them. Fees and funding of the external book move to the reduced lots; round trips made wholly in the external book
// stay unassigned. The external book must be fully consumed, otherwise *UnexplainedExternalError is returned and the
// caller rolls back. No lot is changed when the external book is already flat. Call it inside Store.Atomically.
func (s *Store) ReduceLotsByExternal(ctx context.Context, id string, instrument ledger.Instrument, atMS int64, source ExternalSource) (ExternalReduction, error) {
	result := ExternalReduction{Instrument: instrument, AtMS: atMS, FillAtMS: source.FillAtMS, VenueOrderIDs: source.OrderIDs}
	if !ledger.CanonicalID(id) || atMS < 0 {
		return result, errors.New("execution: invalid external reduction")
	}
	if err := instrument.Validate(); err != nil {
		return result, err
	}
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		lots, externals, _, err := s.settlementBook(tx, instrument, "external reduction")
		if err != nil {
			return err
		}
		var external ledger.VirtualLot
		for _, e := range externals {
			if e.Instrument.ID == instrument.ID {
				external = e
			}
		}
		if external.SignedSteps == 0 {
			return nil
		}
		sort.Slice(lots, func(i, j int) bool {
			if lots[i].Strategy != lots[j].Strategy {
				return lots[i].Strategy < lots[j].Strategy
			}
			return lots[i].ID < lots[j].ID
		})
		sign := int64(1)
		if external.SignedSteps < 0 {
			sign = -1
		}
		total := ledger.AbsSteps(external.SignedSteps)
		var reducible int64
		var reduced []ledger.VirtualLot
		for _, lot := range lots {
			if lot.Instrument.ID == instrument.ID && lot.SignedSteps*sign < 0 {
				reducible += ledger.AbsSteps(lot.SignedSteps)
				reduced = append(reduced, lot)
			}
		}
		if reducible < total {
			return &UnexplainedExternalError{Instrument: instrument.ID, Steps: sign * (total - reducible)}
		}
		side := ledger.Buy
		if sign < 0 {
			side = ledger.Sell
		}
		currency := instrument.SettlementCurrency
		remaining, basisLeft, feeLeft, fundLeft := total, external.CostBasis, external.Fees, external.Funding
		var cashes []dnum.Dec
		var updated []ledger.VirtualLot
		for _, lot := range reduced {
			if remaining == 0 {
				break
			}
			steps := min(remaining, ledger.AbsSteps(lot.SignedSteps))
			// the last share takes the remainder, so every amount is consumed exactly once
			notional, fee, funding := basisLeft, feeLeft, fundLeft
			if steps != remaining {
				share := func(v dnum.Dec) dnum.Dec {
					out, _ := v.Mul(dnum.NewFromInt(steps)).QuoRem(dnum.NewFromInt(remaining), instrument.MoneyScale)
					return out
				}
				notional, fee, funding = share(basisLeft), share(feeLeft), share(fundLeft)
			}
			remaining, basisLeft, feeLeft, fundLeft = remaining-steps, basisLeft.Sub(notional), feeLeft.Sub(fee), fundLeft.Sub(funding)
			before := lot.SignedSteps
			realized, err := ledger.UpdateLot(&lot, side, ledger.ExitIntent, steps, notional, fee)
			if err != nil {
				return err
			}
			lot.Funding = lot.Funding.Add(funding)
			updated = append(updated, lot)
			cashes = append(cashes, ledger.TradeCash(instrument, side, notional, realized, fee).Add(funding))
			result.Lots = append(result.Lots, ExternalReductionLot{Strategy: lot.Strategy, Lot: lot.ID, Before: before, After: lot.SignedSteps,
				Notional: notional, RealizedPnL: realized, Fee: fee, Funding: funding})
		}
		payload, err := ledger.Payload(result)
		if err != nil {
			return err
		}
		if fresh, err := s.RecordEvent(tx, id, ExternalReductionKind, payload); err != nil || !fresh {
			return err
		}
		strategyCash := dnum.Zero
		for n, lot := range updated {
			change := result.Lots[n]
			if err := s.WriteLot(tx, lot); err != nil {
				return err
			}
			strategyCash = strategyCash.Add(cashes[n])
			if err := s.addCashIn(tx, currency, lot.Strategy, cashes[n]); err != nil {
				return err
			}
			if err := s.addStrategyTotalsIn(tx, currency, lot.Strategy, change.Fee, change.Funding); err != nil {
				return err
			}
			if err := s.Ledger(tx, ledger.LedgerEntry{EventID: id, Kind: ExternalReductionKind, Strategy: lot.Strategy, Lot: lot.ID,
				QuantityDelta: sign * (ledger.AbsSteps(change.Before) - ledger.AbsSteps(change.After)), CashDelta: cashes[n],
				RealizedPnL: change.RealizedPnL, Fee: change.Fee, AtMS: atMS}); err != nil {
				return err
			}
		}
		// Reverse what the unassigned book was charged for the netted quantity; its realized round trips stay.
		unassigned := external.Fees.Sub(external.Funding)
		if instrument.IsCashSettled() {
			unassigned = unassigned.Add(dnum.NewFromInt(sign).Mul(external.CostBasis))
		}
		if err := s.addCashIn(tx, currency, "", unassigned); err != nil {
			return err
		}
		body, err := ledger.Payload(ledger.VirtualLot{ID: external.ID, Instrument: external.Instrument, RealizedPnL: external.RealizedPnL})
		if err != nil {
			return err
		}
		if err := tx.Repo.PutExternalPosition(instrument.ID, 0, body); err != nil {
			return err
		}
		if err := s.Ledger(tx, ledger.LedgerEntry{EventID: id, Kind: ExternalReductionKind, QuantityDelta: -external.SignedSteps,
			CashDelta: unassigned, Fee: external.Fees.Neg(), AtMS: atMS}); err != nil {
			return err
		}
		if err := s.reclassifyIn(tx, currency, id, strategyCash.Add(unassigned), atMS); err != nil {
			return err
		}
		return s.CommitAccountEvent(tx, id, dnum.Zero, nil)
	})
	return result, err
}
