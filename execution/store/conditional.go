package store

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
)

func (s *Store) ValidateConditionalSend(ctx context.Context, order ledger.OrderIntent, plan ledger.Plan) error {
	reservation, err := ledger.ConditionalReservationFor(plan, order)
	if err != nil || reservation == nil {
		return err
	}
	snapshot, err := s.Snapshot(ctx)
	if err != nil {
		return err
	}
	if snapshot.RiskFrozen || !ledger.ExclusiveOrderLot(snapshot, order.Instrument.ID, plan.Targets, plan.ContributorConstraints) {
		return errors.New("execution: conditional protection no longer owns an exclusive instrument")
	}
	intent := reservation.Intent
	held, err := conditionalHeldSteps(snapshot, order, intent)
	if err != nil {
		return err
	}
	if err := checkConditionalTarget(plan, intent, held); err != nil {
		return err
	}
	if err := checkConditionalWorking(snapshot, order, intent); err != nil {
		return err
	}
	definitions, err := s.LoadPendingBook(ctx)
	if err != nil {
		return err
	}
	var pendingIntents []ledger.EligibleIntent
	for _, definition := range definitions {
		pendingIntents = append(pendingIntents, definition.Order.Entry)
		if definition.Order.Exit != nil {
			pendingIntents = append(pendingIntents, *definition.Order.Exit)
		}
	}
	if !ledger.ExclusiveOrderLot(snapshot, order.Instrument.ID, plan.Targets, pendingIntents) {
		return errors.New("execution: pending contributor conflicts with conditional protection")
	}
	return checkConditionalSource(definitions, order, intent, held)
}

// conditionalHeldSteps is the signed quantity of the protected lot, which must equal the actual position and
// cover the reduction.
func conditionalHeldSteps(snapshot ledger.AccountSnapshot, order ledger.OrderIntent, intent ledger.EligibleIntent) (int64, error) {
	var held, actual int64
	for _, lot := range snapshot.Lots {
		if lot.Strategy == intent.Strategy && lot.ID == intent.Lot && lot.Instrument.ID == intent.Instrument {
			held = lot.SignedSteps
		}
	}
	for _, position := range snapshot.ActualPositions {
		if position.Instrument.ID == intent.Instrument {
			actual = position.SignedSteps
		}
	}
	if held == 0 || actual != held || order.Steps > ledger.AbsSteps(held) || order.Side == ledger.Buy && held > 0 || order.Side == ledger.Sell && held < 0 {
		return 0, errors.New("execution: conditional reduction exceeds exclusive actual holdings")
	}
	return held, nil
}

// checkConditionalTarget requires the plan to carry an owner target for the protected lot, unchanged from the
// held quantity.
func checkConditionalTarget(plan ledger.Plan, intent ledger.EligibleIntent, held int64) error {
	targetFound := false
	for _, target := range plan.Targets {
		if target.Instrument == intent.Instrument && target.Strategy == intent.Strategy && target.Lot == intent.Lot {
			if target.SignedSteps != held {
				return errors.New("execution: conditional protection conflicts with a changed position target")
			}
			targetFound = true
		}
	}
	if !targetFound {
		return errors.New("execution: conditional protection requires an unchanged owner target")
	}
	return nil
}

// checkConditionalWorking rejects the send while another order of the instrument is uncertain, unprotected
// or already carries the same conditional kind.
func checkConditionalWorking(snapshot ledger.AccountSnapshot, order ledger.OrderIntent, intent ledger.EligibleIntent) error {
	for _, working := range snapshot.Orders {
		if working.Intent.ID == order.ID || TerminalOrder(string(working.State)) || working.State == ledger.OrderPrepared {
			continue
		}
		if working.State == ledger.OrderUnknown || working.State == ledger.OrderSending || working.State == ledger.OrderCancelPending {
			return errors.New("execution: uncertain order blocks conditional protection")
		}
		if working.Intent.Instrument.ID == intent.Instrument && working.Intent.Conditional == nil {
			return errors.New("execution: working execution conflicts with conditional protection")
		}
		if working.Intent.Instrument.ID == intent.Instrument && working.Intent.Conditional != nil && working.Intent.Conditional.Kind == order.Conditional.Kind {
			return errors.New("execution: duplicate live conditional protection")
		}
	}
	return nil
}

// checkConditionalSource matches the order's descriptor against the pending protection it was derived from.
func checkConditionalSource(definitions []ledger.PendingDefinition, order ledger.OrderIntent, intent ledger.EligibleIntent, held int64) error {
	for _, definition := range definitions {
		pending := definition.Order
		if pending.Strategy != intent.Strategy || pending.Lot != intent.Lot || definition.Instrument.ID != intent.Instrument {
			continue
		}
		expectedInstrument, _ := ledger.Payload(definition.Instrument)
		actualInstrument, _ := ledger.Payload(order.Instrument)
		if expectedInstrument != actualInstrument {
			return errors.New("execution: conditional instrument differs from pending source")
		}
		if pending.ProtectionDone[string(order.Conditional.Kind)] || pending.Exit != nil && pending.Exit.State != ledger.Filled && pending.Exit.State != ledger.Canceled && pending.Exit.State != ledger.Expired {
			return errors.New("execution: conditional protection source already exited or replaced")
		}
		if !definition.Policy.PrefersNativeProtection() {
			return errors.New("execution: conditional protection policy no longer permits venue placement")
		}
		trigger, exists := pending.Protections[string(order.Conditional.Kind)]
		if !exists || trigger.Triggered || intent.QuantitySteps != min(trigger.QuantitySteps, ledger.AbsSteps(held)) || !order.Conditional.TriggerPrice.Equal(pending.ProtectionLevels[string(order.Conditional.Kind)]) || !order.Conditional.Limit.Equal(trigger.Conditions.Limit) {
			return errors.New("execution: conditional descriptor differs from pending protection")
		}
		hash, err := ledger.ConditionalSourceHash(definition, order.Conditional.Kind)
		if err != nil || hash != order.Conditional.SourceHash {
			return errors.Join(errors.New("execution: conditional protection source changed"), err)
		}
		return nil
	}
	return errors.New("execution: conditional protection source is not registered")
}
