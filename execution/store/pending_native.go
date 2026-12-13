package store

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
)

// applyNativeFillState runs in the same transaction as the trade ledger. The
// next unrelated strategy revision cannot carry the old pre-fill target.
func (s *Store) applyNativeFillState(ctx context.Context, tx *StoreTxn, order ledger.StoredOrder, report ledger.FillReport, filled int64) error {
	if order.Intent.Conditional == nil {
		return nil
	}
	ctx = context.WithValue(ctx, StoreTxContextKey{}, ScopedStoreTx{Store: s, Tx: tx})
	book, err := s.LoadPendingBook(ctx)
	if err != nil {
		return err
	}
	latest, err := s.LatestPlan(ctx)
	if err != nil {
		return err
	}
	allocation := order.Intent.Allocations[0]
	for n := range book {
		o := &book[n].Order
		if o.Strategy != allocation.Strategy || o.Lot != allocation.Lot || book[n].Instrument.ID != order.Intent.Instrument.ID {
			continue
		}
		var lot ledger.VirtualLot
		err = s.Commit(ctx, func(tx *StoreTxn) error {
			var e error
			lot, e = s.readLot(tx, o.Strategy, o.Lot, order.Intent.Instrument)
			return e
		})
		if err != nil {
			return err
		}
		explicitExit := o.Exit != nil && o.Exit.State != ledger.Filled && o.Exit.State != ledger.Canceled && o.Exit.State != ledger.Expired
		desired := lot.SignedSteps
		if explicitExit {
			// Preserve the absolute exit goal in durable state too: a process
			// restart between this fill and command admission loses local copies.
			if lot.SignedSteps > 0 {
				desired = max(int64(0), min(o.Desired, lot.SignedSteps))
			} else if lot.SignedSteps < 0 {
				desired = min(int64(0), max(o.Desired, lot.SignedSteps))
			}
		} else {
			o.LastProtection = order.Intent.Conditional.Kind
		}
		o.Desired, o.Canceled, o.Entry.State = desired, true, ledger.Canceled
		o.NativeFillPlanID, o.LastNativeFill = latest.ID, report.EventID
		o.LastNativeProtection = order.Intent.Conditional.Kind
		kind := string(order.Intent.Conditional.Kind)
		if o.ProtectionDone == nil {
			o.ProtectionDone = map[string]bool{}
		}
		o.ProtectionDone[kind] = filled == order.Intent.Steps
		trigger := o.Protections[kind]
		trigger.Triggered = true
		trigger.FilledSteps = filled
		o.Protections[kind] = trigger
		if filled < order.Intent.Steps {
			o.NativeProtectionID, o.NativeProtectionKind = order.Intent.ID, order.Intent.Conditional.Kind
		} else {
			o.NativeProtectionID, o.NativeProtectionKind = "", ""
		}
		checkpoint, e := PendingBookCheckpoint(book)
		if e != nil {
			return e
		}
		return s.SaveAcceptedCheckpoint(ctx, checkpoint)
	}
	return errors.New("execution: native fill has no pending source")
}
