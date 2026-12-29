package account

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

type PendingProtectionRequest struct {
	Order      *ledger.PendingOrder
	Instrument ledger.Instrument
	Specs      []ledger.PositionProtection
	Policy     ledger.OrderPolicy
}

type PendingProtectionTrigger struct {
	Strategy ledger.StrategyID
	Lot      ledger.VirtualLotID
	Kind     ledger.ProtectionKind
}

type PendingEntryRequest struct {
	Order      *ledger.PendingOrder
	Instrument ledger.Instrument
	Policy     ledger.OrderPolicy
}

func pendingLot(snapshot ledger.AccountSnapshot, order *ledger.PendingOrder, instrument string) ledger.VirtualLot {
	for _, lot := range snapshot.Lots {
		if lot.Strategy == order.Strategy && lot.ID == order.Lot && lot.Instrument.ID == instrument {
			return lot
		}
	}
	return ledger.VirtualLot{}
}

func PendingQuote(quotes map[string]ledger.VisibleQuote, instrument string, now int64) (ledger.VisibleQuote, dnum.Dec, error) {
	q, ok := quotes[instrument]
	if !ok || !q.Bid.IsPositive() || q.Ask.LessThan(q.Bid) || q.AtMS <= 0 || q.AtMS > q.ReceivedMS || q.ReceivedMS > now || q.ValidUntilMS <= now {
		return q, dnum.Zero, ledger.ErrQuoteExpired("pending order quote stale or unavailable: " + instrument)
	}
	return q, q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2)), nil
}

func pendingEntryOrder(order ledger.StoredOrder, pending *ledger.PendingOrder, instrument string) bool {
	if order.Intent.Instrument.ID != instrument || order.State == ledger.OrderFilled || order.State == ledger.OrderCanceled || order.State == ledger.OrderRejected {
		return false
	}
	for _, allocation := range order.Intent.Allocations {
		if allocation.Kind == ledger.EntryIntent && allocation.Strategy == pending.Strategy && allocation.Lot == pending.Lot {
			return true
		}
	}
	return false
}

func (s *SharedAccount) CancelPendingOrder(ctx context.Context, id string, now int64) error {
	if err := s.executorFor(ctx).Cancel(id, now); err != nil {
		return err
	}
	final, err := s.AccountStore.Order(ctx, id)
	if err != nil {
		return err
	}
	if final.State != ledger.OrderCanceled && final.State != ledger.OrderFilled && final.State != ledger.OrderRejected {
		return fmt.Errorf("execution: pending reservation awaiting final cancellation: %s", id)
	}
	return nil
}

func (s *SharedAccount) cancelPendingReservations(ctx context.Context, snapshot ledger.AccountSnapshot, pending *ledger.PendingOrder, instrument string, kind ledger.IntentKind, now int64, limitsOnly bool) error {
	orders := append([]ledger.StoredOrder(nil), snapshot.Orders...)
	sort.Slice(orders, func(i, j int) bool { return orders[i].Intent.ID < orders[j].Intent.ID })
	for _, order := range orders {
		if order.Intent.Instrument.ID != instrument || limitsOnly && !order.Intent.Limit.IsPositive() || order.State == ledger.OrderFilled || order.State == ledger.OrderCanceled || order.State == ledger.OrderRejected {
			continue
		}
		for _, allocation := range order.Intent.Allocations {
			if allocation.Kind == kind && allocation.Strategy == pending.Strategy && allocation.Lot == pending.Lot {
				if err := s.CancelPendingOrder(ctx, order.Intent.ID, now); err != nil {
					return err
				}
				break
			}
		}
	}
	return nil
}

// cancelPendingEntries settles the final venue highwater before callers change
// virtual targets. A failed cancellation leaves the pending state retryable.
func (s *SharedAccount) cancelPendingEntries(ctx context.Context, snapshot ledger.AccountSnapshot, pending *ledger.PendingOrder, instrument string, now int64, limitsOnly bool) error {
	orders := append([]ledger.StoredOrder(nil), snapshot.Orders...)
	sort.Slice(orders, func(i, j int) bool { return orders[i].Intent.ID < orders[j].Intent.ID })
	for _, order := range orders {
		if pendingEntryOrder(order, pending, instrument) && (!limitsOnly || order.Intent.Limit.IsPositive()) {
			if err := s.CancelPendingOrder(ctx, order.Intent.ID, now); err != nil {
				return err
			}
		}
	}
	return nil
}

// AdvancePendingProtections runs inside WithState. The caller persists the
// pending checkpoints and translates trigger metadata into presentation tags.
func (s *SharedAccount) AdvancePendingProtections(ctx context.Context, requests []PendingProtectionRequest, quotes map[string]ledger.VisibleQuote, now int64) ([]PendingProtectionTrigger, error) {
	requests = append([]PendingProtectionRequest(nil), requests...)
	for _, request := range requests {
		if request.Order == nil {
			return nil, errors.New("execution: nil pending protection order")
		}
	}
	sort.SliceStable(requests, func(i, j int) bool { return store.PendingLess(requests[i].Order, requests[j].Order) })
	if err := s.PrepareNativeProtections(ctx, requests, now); err != nil {
		return nil, err
	}
	var triggered []PendingProtectionTrigger
	for _, request := range requests {
		snapshot, err := s.AccountStore.Snapshot(ctx)
		if err != nil {
			return triggered, err
		}
		lot := pendingLot(snapshot, request.Order, request.Instrument.ID)
		if lot.SignedSteps == 0 {
			continue
		}
		q, price, err := PendingQuote(quotes, request.Instrument.ID, now)
		if err != nil {
			return triggered, err
		}
		kind, steps, err := request.Order.AdvanceProtection(s.AccountKey(), request.Instrument, request.Specs, lot.SignedSteps, lot.CostBasis, price, now, q.Bar)
		if err != nil {
			return triggered, err
		}
		if steps == 0 {
			continue
		}
		selected := request.Order.Protections[string(kind)]
		if err := s.cancelNativeForLot(ctx, request.Order, now); err != nil {
			return triggered, err
		}
		if err := s.cancelPendingEntries(ctx, snapshot, request.Order, request.Instrument.ID, now, false); err != nil {
			return triggered, err
		}
		final, err := s.AccountStore.Snapshot(ctx)
		if err != nil {
			return triggered, err
		}
		finalLot := pendingLot(final, request.Order, request.Instrument.ID)
		// Final native fills may refresh the book; retain this round's local latch.
		request.Order.Protections[string(kind)] = selected
		if err := request.Order.CommitProtection(kind, steps, ledger.AbsSteps(lot.SignedSteps), finalLot.SignedSteps); err != nil {
			return triggered, err
		}
		triggered = append(triggered, PendingProtectionTrigger{Strategy: request.Order.Strategy, Lot: request.Order.Lot, Kind: kind})
	}
	return triggered, nil
}

// AdvancePendingEntries accounts for every pending entry/exit and the carried
// factor targets, not just the orders being evaluated at this quote. Callers
// supply the complete pending set and invoke this inside WithState.
func (s *SharedAccount) AdvancePendingEntries(ctx context.Context, requests []PendingEntryRequest, quotes map[string]ledger.VisibleQuote, now int64) error {
	requests = append([]PendingEntryRequest(nil), requests...)
	var intents []ledger.EligibleIntent
	for _, request := range requests {
		if request.Order == nil {
			return errors.New("execution: nil pending entry order")
		}
		intents = append(intents, request.Order.Entry)
		if request.Order.Exit != nil {
			intents = append(intents, *request.Order.Exit)
		}
	}
	sort.SliceStable(requests, func(i, j int) bool { return store.PendingLess(requests[i].Order, requests[j].Order) })
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	plan, err := s.AccountStore.LatestPlan(ctx)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	adv := pendingAdvance{s: s, ctx: ctx, snapshot: snapshot, targets: plan.Targets, intents: intents, quotes: quotes, now: now}
	// Cancellation is a preflight: no pending target advances until every
	// affected venue reservation has an authoritative terminal snapshot.
	var exits []pendingExitUpdate
	for _, request := range requests {
		// Exclusivity scans every order and intent of the account and only a live entry or exit asks for it: the
		// book also keeps every finished lot, on every quote tick.
		entryOpen := !request.Order.Canceled && request.Order.Entry.State != ledger.Filled
		exitOpen := request.Order.Exit != nil && request.Order.Exit.State != ledger.Filled && request.Order.Exit.State != ledger.Canceled && request.Order.Exit.State != ledger.Expired
		exclusive := (entryOpen || exitOpen) && ledger.ExclusiveOrderLot(adv.snapshot, request.Instrument.ID, adv.targets, intents)
		q, price, err := PendingQuote(quotes, request.Instrument.ID, now)
		if err != nil {
			return err
		}
		if err := adv.preflightEntry(request, q, price, exclusive); err != nil {
			return err
		}
		update, err := adv.preflightExit(request, q, price, exclusive)
		if err != nil {
			return err
		}
		if update != nil {
			exits = append(exits, *update)
		}
	}
	adv.snapshot, err = s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	for _, update := range exits {
		applyPendingExitUpdate(adv.snapshot, update)
	}
	for _, request := range requests {
		if request.Order.Canceled || request.Order.Entry.State == ledger.Filled {
			continue
		}
		q, price, err := PendingQuote(quotes, request.Instrument.ID, now)
		if err != nil {
			return err
		}
		if q.Fallback {
			continue // a ticker price closes and protects positions; entries wait for depth
		}
		lot := pendingLot(adv.snapshot, request.Order, request.Instrument.ID)
		exclusive := ledger.ExclusiveOrderLot(adv.snapshot, request.Instrument.ID, adv.targets, intents)
		if err := request.Order.AdvanceEntry(price, now, q.Bar, lot.SignedSteps, request.Policy, exclusive); err != nil {
			return err
		}
	}
	return nil
}

// pendingAdvance is the read state of one AdvancePendingEntries pass.
type pendingAdvance struct {
	s        *SharedAccount
	ctx      context.Context
	snapshot ledger.AccountSnapshot
	targets  []ledger.ExecutableTarget
	intents  []ledger.EligibleIntent
	quotes   map[string]ledger.VisibleQuote
	now      int64
}

type pendingExitUpdate struct {
	request PendingEntryRequest
	expired bool
}

// preflightEntry previews the entry advance of one request and cancels the venue reservations of an entry that
// can no longer be placed.
func (a *pendingAdvance) preflightEntry(request PendingEntryRequest, q ledger.VisibleQuote, price dnum.Dec, exclusive bool) error {
	if request.Order.Canceled || request.Order.Entry.State == ledger.Filled {
		return nil
	}
	preview := *request.Order
	lot := pendingLot(a.snapshot, request.Order, request.Instrument.ID)
	if err := preview.AdvanceEntry(price, a.now, q.Bar, lot.SignedSteps, request.Policy, exclusive); err != nil {
		return err
	}
	if preview.Entry.State == ledger.Filled {
		return nil
	}
	strict := preview.Entry
	available, err := strict.Evaluate(price, a.now, q.Bar)
	if err != nil {
		return err
	}
	delegated, err := preview.Entry.AvailableForSubmission(price, a.now, q.Bar)
	if err != nil {
		return err
	}
	// Ordinary executable limits remain live. Only a nonmarketable
	// reservation loses its sole-contributor delegation.
	if available == 0 && (!exclusive || delegated == 0) {
		return a.s.cancelPendingReservations(a.ctx, a.snapshot, request.Order, request.Instrument.ID, ledger.EntryIntent, a.now, preview.Entry.State != ledger.Expired)
	}
	return nil
}

// preflightExit previews the exit admission of one request; a non-nil result is an exit whose venue
// reservations were canceled and whose state must be reset once the final snapshot is read.
func (a *pendingAdvance) preflightExit(request PendingEntryRequest, q ledger.VisibleQuote, price dnum.Dec, exclusive bool) (*pendingExitUpdate, error) {
	exit := request.Order.Exit
	if exit == nil || exit.State == ledger.Filled || exit.State == ledger.Canceled || exit.State == ledger.Expired {
		return nil, nil
	}
	// Imported venue exits retain their original placement contract. Only
	// limits delegated by this controller participate in retreat policy.
	if len(request.Order.NativeExitOrders) > 0 && exit.VenueLimit == nil {
		preview := *exit
		if _, err := preview.Evaluate(price, a.now, q.Bar); err != nil {
			return nil, err
		}
		if preview.State != ledger.Expired {
			return nil, nil
		}
	}
	if pendingLot(a.snapshot, request.Order, request.Instrument.ID).SignedSteps == request.Order.Desired {
		return nil, nil
	}
	preview := *exit
	if err := request.Policy.Admit(&preview, price, a.now, q.Bar, exclusive); err != nil {
		return nil, err
	}
	strict := preview
	available, err := strict.Evaluate(price, a.now, q.Bar)
	if err != nil {
		return nil, err
	}
	delegated, err := preview.AvailableForSubmission(price, a.now, q.Bar)
	if err != nil {
		return nil, err
	}
	if available == 0 && (!exclusive || delegated == 0) {
		if err := a.s.cancelPendingReservations(a.ctx, a.snapshot, request.Order, request.Instrument.ID, ledger.ExitIntent, a.now, preview.State != ledger.Expired); err != nil {
			return nil, err
		}
		return &pendingExitUpdate{request: request, expired: preview.State == ledger.Expired}, nil
	}
	return nil, nil
}

// applyPendingExitUpdate resets the exit of an order whose reservations were canceled against the final snapshot.
func applyPendingExitUpdate(snapshot ledger.AccountSnapshot, update pendingExitUpdate) {
	order := update.request.Order
	held := pendingLot(snapshot, order, update.request.Instrument.ID).SignedSteps
	order.Exit.VenueLimit = nil
	order.NativeExitOrders = nil
	// Desired is the original absolute goal, not a fresh reduction.
	remaining := ledger.AbsSteps(held) - ledger.AbsSteps(order.Desired)
	remaining = max(int64(0), min(remaining, order.Exit.QuantitySteps))
	order.Exit.FilledSteps = order.Exit.QuantitySteps - remaining
	order.Exit.ReservedSteps = 0
	if update.expired {
		order.Exit.State = ledger.Expired
		order.Desired = held
	}
}

func (b *SharedAccountBorrow) AdvancePendingProtections(ctx context.Context, requests []PendingProtectionRequest, quotes map[string]ledger.VisibleQuote, now int64) ([]PendingProtectionTrigger, error) {
	var triggered []PendingProtectionTrigger
	err := b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, ctx)
		defer done()
		var err error
		triggered, err = s.AdvancePendingProtections(ctx, requests, quotes, now)
		return err
	})
	return triggered, err
}

func (b *SharedAccountBorrow) AdvancePendingEntries(ctx context.Context, requests []PendingEntryRequest, quotes map[string]ledger.VisibleQuote, now int64) error {
	return b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, ctx)
		defer done()
		return s.AdvancePendingEntries(ctx, requests, quotes, now)
	})
}
