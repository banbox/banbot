package account

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


func pendingIdentity(strategy ledger.StrategyID, lot ledger.VirtualLotID) string {
	return ledger.RebalanceID(strategy, lot)
}


func liveConditional(order ledger.StoredOrder) bool {
	return order.Intent.Conditional != nil && !store.TerminalOrder(string(order.State))
}


func copyNativeFill(target *ledger.PendingOrder, source ledger.PendingOrder) {
	if source.LastNativeFill == "" || source.LastNativeFill == target.LastNativeFill {
		return
	}
	explicitExit := target.Exit != nil && target.Exit.State != ledger.Filled && target.Exit.State != ledger.Canceled && target.Exit.State != ledger.Expired
	desired, protection := target.Desired, target.LastProtection
	target.Desired = source.Desired
	if explicitExit {
		// A final native fill reduces available inventory, not the caller's exit.
		if source.Desired > 0 {
			target.Desired = max(int64(0), min(desired, source.Desired))
		} else if source.Desired < 0 {
			target.Desired = min(int64(0), max(desired, source.Desired))
		}
	}
	target.Entry.State, target.Canceled = ledger.Canceled, true
	target.LastNativeFill, target.NativeFillPlanID = source.LastNativeFill, source.NativeFillPlanID
	target.LastNativeProtection = source.LastNativeProtection
	target.LastProtection = source.LastProtection
	if explicitExit {
		target.LastProtection = protection
	}
	target.NativeProtectionID, target.NativeProtectionKind = source.NativeProtectionID, source.NativeProtectionKind
	if target.Protections == nil {
		target.Protections = map[string]ledger.EligibleIntent{}
	}
	if target.ProtectionDone == nil {
		target.ProtectionDone = map[string]bool{}
	}
	kind := source.LastNativeProtection
	if kind == "" { // Older checkpoints used LastProtection for both roles.
		kind = source.LastProtection
	}
	key := string(kind)
	target.Protections[key] = source.Protections[key]
	target.ProtectionDone[key] = source.ProtectionDone[key]

}


func (s *SharedAccount) syncNativeFills(ctx context.Context, requests []PendingProtectionRequest) error {
	book, err := s.AccountStore.LoadPendingBook(ctx)
	if err != nil {
		return err
	}
	byLot := make(map[string]ledger.PendingOrder, len(book))
	for _, d := range book {
		byLot[pendingIdentity(d.Order.Strategy, d.Order.Lot)] = d.Order
	}
	for _, request := range requests {
		if request.Order != nil {
			copyNativeFill(request.Order, byLot[pendingIdentity(request.Order.Strategy, request.Order.Lot)])
		}
	}
	return nil
}


// prepareNativeProtections refreshes authoritative native fills before local
// siblings evaluate. A lost acknowledgement or inconclusive cancellation stops
// this round; it is not a capability fallback.
func (s *SharedAccount) PrepareNativeProtections(ctx context.Context, requests []PendingProtectionRequest, now int64) error {
	if err := s.syncNativeFills(ctx, requests); err != nil {
		return err
	}
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	byLot := make(map[string]PendingProtectionRequest, len(requests))
	for _, request := range requests {
		if request.Order == nil {
			return errors.New("execution: nil pending protection order")
		}
		request.Order.NativeProtectionID, request.Order.NativeProtectionKind = "", ""
		byLot[pendingIdentity(request.Order.Strategy, request.Order.Lot)] = request
	}
	sort.Slice(snapshot.Orders, func(i, j int) bool { return snapshot.Orders[i].Intent.ID < snapshot.Orders[j].Intent.ID })
	for _, order := range snapshot.Orders {
		if !liveConditional(order) || len(order.Intent.Allocations) != 1 {
			continue
		}
		allocation := order.Intent.Allocations[0]
		request, exists := byLot[pendingIdentity(allocation.Strategy, allocation.Lot)]
		if !exists {
			continue
		}
		if order.State != ledger.OrderPrepared {
			if err := s.executorFor(ctx).Recover(order.Intent.ID); err != nil {
				return err
			}
		}
		if err := s.syncNativeFills(ctx, requests); err != nil {
			return err
		}
		current, err := s.AccountStore.Order(ctx, order.Intent.ID)
		if err != nil {
			return err
		}
		if !liveConditional(current) {
			continue
		}
		definition := ledger.PendingDefinition{Order: *request.Order, Instrument: request.Instrument, Specs: request.Specs, Policy: request.Policy}
		hash, hashErr := ledger.ConditionalSourceHash(definition, current.Intent.Conditional.Kind)
		activeExit := request.Order.Exit != nil && request.Order.Exit.State != ledger.Filled && request.Order.Exit.State != ledger.Canceled && request.Order.Exit.State != ledger.Expired
		if current.State == ledger.OrderPrepared || !request.Policy.PrefersNativeProtection() || activeExit || hashErr != nil || hash != current.Intent.Conditional.SourceHash {
			if err := s.CancelPendingOrder(ctx, current.Intent.ID, now); err != nil {
				return err
			}
			if err := s.syncNativeFills(ctx, requests); err != nil {
				return err
			}
			request.Order.NativeProtectionID, request.Order.NativeProtectionKind = "", ""
			continue
		}
		request.Order.NativeProtectionID, request.Order.NativeProtectionKind = current.Intent.ID, current.Intent.Conditional.Kind
		if request.Order.ProtectionPlacement == nil {
			request.Order.ProtectionPlacement = map[string]ledger.ProtectionPlacement{}
		}
		request.Order.ProtectionPlacement[string(current.Intent.Conditional.Kind)] = ledger.ProtectionPlacement{Requested: ledger.NativePreferredProtection, Effective: "native", Reason: "verified_conditional", OrderID: current.Intent.ID}
	}
	return nil
}


func (s *SharedAccount) cancelNativeForLot(ctx context.Context, order *ledger.PendingOrder, now int64) error {
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	for _, working := range snapshot.Orders {
		if !liveConditional(working) {
			continue
		}
		for _, allocation := range working.Intent.Allocations {
			if allocation.Strategy == order.Strategy && allocation.Lot == order.Lot {
				if err := s.CancelPendingOrder(ctx, working.Intent.ID, now); err != nil {
					return err
				}
				break
			}
		}
	}
	order.NativeProtectionID, order.NativeProtectionKind = "", ""
	if err := s.syncNativeFills(ctx, []PendingProtectionRequest{{Order: order}}); err != nil {
		return err
	}
	order.NativeProtectionID, order.NativeProtectionKind = "", ""
	return nil
}


// Native reservations are canceled before any new owner or changed target can
// share their instrument. Cancellation consumes its final fills first.
func (s *SharedAccount) revokeConditionalReservations(ctx context.Context, updates []StrategyRebalance) error {
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	var incoming []ledger.ExecutableTarget
	for _, update := range updates {
		for _, request := range update.Requests {
			for _, target := range request.Targets {
				target.Instrument = request.Instrument.ID
				incoming = append(incoming, target)
			}
		}
	}
	book, err := s.AccountStore.LoadPendingBook(ctx)
	if err != nil {
		return err
	}
	var intents []ledger.EligibleIntent
	for _, d := range book {
		intents = append(intents, d.Order.Entry)
		if d.Order.Exit != nil {
			intents = append(intents, *d.Order.Exit)
		}
	}
	for _, order := range snapshot.Orders {
		if !liveConditional(order) {
			continue
		}
		cancel := !ledger.ExclusiveOrderLot(snapshot, order.Intent.Instrument.ID, incoming, intents)
		for _, allocation := range order.Intent.Allocations {
			var held int64
			for _, lot := range snapshot.Lots {
				if lot.Strategy == allocation.Strategy && lot.ID == allocation.Lot && lot.Instrument.ID == order.Intent.Instrument.ID {
					held = lot.SignedSteps
				}
			}
			for _, update := range updates {
				if update.Strategy != allocation.Strategy {
					continue
				}
				present := false
				for _, target := range incoming {
					if target.Strategy == allocation.Strategy && target.Lot == allocation.Lot && target.Instrument == order.Intent.Instrument.ID {
						present = true
						cancel = cancel || target.SignedSteps != held
					}
				}
				cancel = cancel || update.Mode == StrategyTargetsFull && !present
			}
		}
		if cancel {
			if err := s.CancelPendingOrder(ctx, order.Intent.ID, updates[0].DecisionMS); err != nil {
				return err
			}
		}
	}
	return nil
}


func (s *SharedAccount) addNativeReservations(ctx context.Context, definitions []ledger.PendingDefinition, requests map[string]*ledger.InstrumentRebalance, snapshot ledger.AccountSnapshot, latest ledger.Plan) error {
	var intents []ledger.EligibleIntent
	for _, d := range definitions {
		intents = append(intents, d.Order.Entry)
		if d.Order.Exit != nil {
			intents = append(intents, *d.Order.Exit)
		}
	}
	for n := range definitions {
		d := &definitions[n]
		o := &d.Order
		if o.ProtectionPlacement == nil {
			o.ProtectionPlacement = map[string]ledger.ProtectionPlacement{}
		}
		lot := pendingLot(snapshot, o, d.Instrument.ID)
		exclusive := ledger.ExclusiveOrderLot(snapshot, d.Instrument.ID, latest.Targets, intents)
		selected := false
		for _, kind := range []ledger.ProtectionKind{ledger.StopLossProtection, ledger.TakeProfitProtection, ledger.TrailingProtection} {
			key := string(kind)
			trigger, exists := o.Protections[key]
			if !exists || o.ProtectionDone[key] {
				continue
			}
			status := ledger.ProtectionPlacement{Requested: ledger.SoftwareProtection, Effective: "local", Reason: "local_policy"}
			if d.Policy.PrefersNativeProtection() {
				status.Requested = ledger.NativePreferredProtection
			}
			if o.NativeProtectionID != "" && o.NativeProtectionKind == kind {
				status.Effective, status.Reason, status.OrderID = "native", "verified_conditional", o.NativeProtectionID
				selected = true
				o.ProtectionPlacement[key] = status
				continue
			}
			reason := ""
			switch {
			case !d.Policy.PrefersNativeProtection():
				reason = "local_policy"
			case !exclusive:
				reason = "shared_instrument"
			case lot.SignedSteps == 0:
				reason = "no_held_position"
			case o.Desired != lot.SignedSteps || o.ResumeEntrySteps > 0:
				reason = "position_transition"
			case !o.Canceled && o.Entry.State != ledger.Filled && o.Entry.QuantitySteps > ledger.AbsSteps(lot.SignedSteps):
				reason = "entry_growth"
			case o.Exit != nil && o.Exit.State != ledger.Filled && o.Exit.State != ledger.Canceled && o.Exit.State != ledger.Expired:
				reason = "explicit_exit"
			case selected || o.NativeProtectionID != "":
				reason = "another_native_protection"
			case trigger.Triggered:
				reason = "already_triggered"
			case kind == ledger.TrailingProtection:
				reason = "native_trailing_state_recovery_unproven"
			}
			condition := ledger.ConditionalOrder{Kind: kind, TriggerPrice: o.ProtectionLevels[key], Limit: trigger.Conditions.Limit, Reference: ledger.MidpointTrigger}
			if reason == "" && checkOrderPriceTick(d.Instrument, condition.TriggerPrice, condition.Limit) != nil {
				// A venue trigger/limit must sit on the tick, or preparing the plan
				// would be refused on every tick and freeze the account. Local
				// protection compares quotes with the level and needs no tick.
				reason = "conditional_price_off_tick"
			}
			if reason == "" {
				var err error
				condition.SourceHash, err = ledger.ConditionalSourceHash(*d, kind)
				if err != nil {
					return err
				}
				if err := ledger.NativeConditionalSupport(s.Opts.Adapter, condition); err != nil {
					reason = "conditional_recovery_or_reference_unproven"
				}
			}
			if reason == "" {
				for _, working := range snapshot.Orders {
					if working.Intent.Instrument.ID == d.Instrument.ID && !store.TerminalOrder(string(working.State)) {
						reason = "working_execution"
						break
					}
				}
			}
			if reason != "" {
				status.Reason = reason
				o.ProtectionPlacement[key] = status
				continue
			}
			steps := min(trigger.QuantitySteps-trigger.FilledSteps, ledger.AbsSteps(lot.SignedSteps))
			if steps <= 0 {
				status.Reason = "no_remaining_quantity"
				o.ProtectionPlacement[key] = status
				continue
			}
			intent := ledger.EligibleIntent{ID: ledger.VirtualIntentID(fmt.Sprintf("native/%s/%s/%s", o.Lot, kind, condition.SourceHash)), Account: o.Entry.Account, Strategy: o.Strategy, Lot: o.Lot, Instrument: d.Instrument.ID, Kind: ledger.ExitIntent, Side: trigger.Side, QuantitySteps: steps, State: ledger.Eligible}
			requests[d.Instrument.ID].ConditionalReservations = append(requests[d.Instrument.ID].ConditionalReservations, ledger.ConditionalReservation{Intent: intent, Condition: condition})
			status.Effective, status.Reason = "native", "verified_conditional"
			o.ProtectionPlacement[key] = status
			selected = true
		}
	}
	return nil
}


func (s *SharedAccount) NativeFillTargets(ctx context.Context, plan ledger.Plan, targets []ledger.ExecutableTarget) ([]ledger.ExecutableTarget, error) {
	targets = append([]ledger.ExecutableTarget(nil), targets...)
	book, err := s.AccountStore.LoadPendingBook(ctx)
	if err != nil {
		return nil, err
	}
	for n := range targets {
		for _, d := range book {
			o := d.Order
			if o.LastNativeFill != "" && o.NativeFillPlanID == plan.ID && targets[n].Strategy == o.Strategy && targets[n].Lot == o.Lot && targets[n].Instrument == d.Instrument.ID {
				targets[n].SignedSteps = o.Desired
			}
		}
	}
	return targets, nil
}
