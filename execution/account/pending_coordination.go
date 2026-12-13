package account

import (
	"context"
	"database/sql"
	"errors"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// CoordinatePending advances execution-owned state and returns strategy-scoped
// absolute targets. It runs inside the account serialization boundary; all
// cancellation final fills precede construction of replacement targets.
func (s *SharedAccount) CoordinatePending(ctx context.Context, definitions []ledger.PendingDefinition, quotes map[string]ledger.VisibleQuote, now int64) ([]ledger.InstrumentRebalance, error) {
	if err := s.ExpirePendingFeeds(ctx, definitions); err != nil {
		return nil, err
	}
	protections := make([]PendingProtectionRequest, 0, len(definitions))
	for n := range definitions {
		d := &definitions[n]
		protections = append(protections, PendingProtectionRequest{Order: &d.Order, Instrument: d.Instrument, Specs: d.Specs, Policy: d.Policy})
	}
	if err := s.PrepareNativeProtections(ctx, protections, now); err != nil {
		return nil, err
	}
	requests := make(map[string]*ledger.InstrumentRebalance)
	var pending []PendingEntryRequest
	for n := range definitions {
		d := &definitions[n]
		requests[d.Instrument.ID] = &ledger.InstrumentRebalance{Instrument: d.Instrument, Quote: quotes[d.Instrument.ID]}
		pending = append(pending, PendingEntryRequest{Order: &d.Order, Instrument: d.Instrument, Policy: d.Policy})
	}
	if err := s.AdvancePendingEntries(ctx, pending, quotes, now); err != nil {
		return nil, err
	}
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	latest, err := s.AccountStore.LatestPlan(ctx)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	for n := range definitions {
		definition := &definitions[n]
		if err := s.coordinateDefinition(ctx, definitions, definition, requests[definition.Instrument.ID], &snapshot, latest, now); err != nil {
			return nil, err
		}
	}
	if err := s.addNativeReservations(ctx, definitions, requests, snapshot, latest); err != nil {
		return nil, err
	}
	var list []ledger.InstrumentRebalance
	for _, request := range requests {
		list = append(list, *request)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Instrument.ID < list[j].Instrument.ID })
	return list, nil
}

// lotFilledSteps is the signed filled quantity of the order's lot in the snapshot.
func lotFilledSteps(snapshot ledger.AccountSnapshot, od *ledger.PendingOrder) int64 {
	var filled int64
	for _, lot := range snapshot.Lots {
		if lot.Strategy == od.Strategy && lot.ID == od.Lot {
			filled = lot.SignedSteps
		}
	}
	return filled
}

// coordinateDefinition advances one pending definition against the account state and appends its absolute
// target and contributor constraints to the instrument's request. An expired entry's cancellation refreshes
// the snapshot for the definitions that follow.
func (s *SharedAccount) coordinateDefinition(ctx context.Context, definitions []ledger.PendingDefinition, definition *ledger.PendingDefinition, request *ledger.InstrumentRebalance, snapshot *ledger.AccountSnapshot, latest ledger.Plan, now int64) error {
	od := &definition.Order
	instrument := definition.Instrument
	q := request.Quote
	filled := lotFilledSteps(*snapshot, od)
	if od.Entry.State == ledger.Expired && !od.Canceled {
		var err error
		if filled, err = s.settleExpiredEntry(ctx, snapshot, od, instrument.ID, now); err != nil {
			return err
		}
	}
	resumePendingEntry(od, filled)
	desired := od.Desired
	confirmedExit := hasConfirmedExit(*snapshot, od)
	if len(od.NativeExitOrders) > 0 {
		var err error
		if desired, err = s.reconcileNativeExits(ctx, od, filled, desired, confirmedExit); err != nil {
			return err
		}
	}
	if od.Exit != nil && desired == filled && od.Exit.State != ledger.Canceled && od.Exit.State != ledger.Expired {
		od.Exit.State = ledger.Filled
	}
	exitReduction := filled > 0 && desired >= 0 && desired < filled || filled < 0 && desired <= 0 && desired > filled
	if od.Exit != nil && exitReduction && !confirmedExit {
		price := q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2))
		var intents []ledger.EligibleIntent
		for _, other := range definitions {
			intents = append(intents, other.Order.Entry)
			if other.Order.Exit != nil {
				intents = append(intents, *other.Order.Exit)
			}
		}
		exclusive := ledger.ExclusiveOrderLot(*snapshot, instrument.ID, latest.Targets, intents)
		if err := definition.Policy.Admit(od.Exit, price, now, q.Bar, exclusive); err != nil {
			return err
		}
		available, err := od.Exit.AvailableForSubmission(price, now, q.Bar)
		if err != nil {
			return err
		}
		if available == 0 {
			desired = filled
		}
	}
	request.Targets = append(request.Targets, ledger.ExecutableTarget{Strategy: od.Strategy, Lot: od.Lot, SignedSteps: desired})
	filledAbs, desiredAbs := filled, desired
	if filledAbs < 0 {
		filledAbs = -filledAbs
	}
	if desiredAbs < 0 {
		desiredAbs = -desiredAbs
	}
	if desiredAbs > filledAbs {
		request.IntentConstraints = append(request.IntentConstraints, od.Entry)
	}
	if desiredAbs < filledAbs && od.Exit != nil {
		request.IntentConstraints = append(request.IntentConstraints, *od.Exit)
	}
	return nil
}

// settleExpiredEntry cancels the venue entries of an expired pending order, re-reads the snapshot and
// freezes the order at its filled quantity.
func (s *SharedAccount) settleExpiredEntry(ctx context.Context, snapshot *ledger.AccountSnapshot, od *ledger.PendingOrder, instrument string, now int64) (int64, error) {
	if err := s.cancelPendingEntries(ctx, *snapshot, od, instrument, now, false); err != nil {
		return 0, err
	}
	fresh, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return 0, err
	}
	*snapshot = fresh
	filled := lotFilledSteps(fresh, od)
	od.Entry.FilledSteps = filled
	if filled < 0 {
		od.Entry.FilledSteps = -filled
	}
	od.Canceled, od.Desired = true, filled
	return filled, nil
}

// resumePendingEntry re-arms an entry that was waiting for its exit to settle.
func resumePendingEntry(od *ledger.PendingOrder, filled int64) {
	if od.ResumeEntrySteps > 0 && filled == od.Desired {
		remaining := filled
		if remaining < 0 {
			remaining = -remaining
		}
		od.Entry.QuantitySteps = remaining + od.ResumeEntrySteps
		od.Entry.FilledSteps = remaining
		od.Entry.State = ledger.PendingCondition
		od.Canceled = false
		od.ResumeEntrySteps = 0
		// The next observed round reevaluates the original pending conditions.
	}
}

// hasConfirmedExit reports whether a venue-confirmed exit order of the lot still has quantity to fill.
func hasConfirmedExit(snapshot ledger.AccountSnapshot, od *ledger.PendingOrder) bool {
	confirmedExit := false
	for _, order := range snapshot.Orders {
		if order.Intent.Conditional != nil || order.State != ledger.OrderAcknowledged && order.State != ledger.OrderPartial {
			continue
		}
		for _, allocation := range order.Intent.Allocations {
			if allocation.Kind == ledger.ExitIntent && allocation.Strategy == od.Strategy && allocation.Lot == od.Lot && allocation.Steps > order.AllocationFilled[allocation.ID] {
				confirmedExit = true
			}
		}
	}
	return confirmedExit
}

// reconcileNativeExits folds the venue-native exit orders into the pending order and returns its (possibly
// reset) desired quantity.
func (s *SharedAccount) reconcileNativeExits(ctx context.Context, od *ledger.PendingOrder, filled, desired int64, confirmedExit bool) (int64, error) {
	canceledNative := false
	var reportedExit int64
	for _, id := range od.NativeExitOrders {
		order, err := s.AccountStore.Order(ctx, id)
		if err != nil {
			return desired, err
		}
		canceledNative = canceledNative || order.State == ledger.OrderCanceled || order.State == ledger.OrderRejected
		for _, allocation := range order.Intent.Allocations {
			if allocation.Kind == ledger.ExitIntent && allocation.Strategy == od.Strategy && allocation.Lot == od.Lot {
				reportedExit += order.AllocationFilled[allocation.ID]
			}
		}
	}
	od.Exit.FilledSteps = reportedExit
	if canceledNative && !confirmedExit {
		od.Desired, desired, od.Exit.State = filled, filled, ledger.Canceled
	}
	if !confirmedExit {
		od.NativeExitOrders = nil
	}
	return desired, nil
}
