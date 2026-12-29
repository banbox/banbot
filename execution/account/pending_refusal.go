package account

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// A venue refusal ends the pending entry or exit that planned the order (submit_policy.go). Without it the
// autonomous tick would plan the unmet target again on its next beat and send a new order every time: the
// refusal is final for that request, the strategy hears about it once and decides what to do next.

// RejectOrderHalted is the code of a command refused while the account's order-rate guard is tripped.
const RejectOrderHalted = "order_halted"

// RejectVenueCanceled ends a pending entry or exit whose resting limit order was cancelled on the exchange.
const RejectVenueCanceled = "venue_canceled"

// refusalRecord is the audit payload kept with the terminated lot.
type refusalRecord struct {
	Code       string
	Instrument string
	OrderID    string
	Kind       ledger.IntentKind
	AtMS       int64
	// retried: the protection that placed the order triggers again
	retried  bool
	strategy ledger.StrategyID
}

// requireSending refuses new commands and ticks while the order-rate guard of the account is tripped. Nothing is
// committed before this check, so a refused command leaves no pending definition behind.
func (s *SharedAccount) RequireSending(command bool) error {
	if s.Guard == nil || !s.Guard.State().Halted {
		return nil
	}
	if command {
		return &ledger.RejectedError{Code: RejectOrderHalted, Err: ErrOrderRateHalted}
	}
	return errOrderHaltedTick
}

// errOrderHaltedTick marks a tick that planned nothing because sending is halted; callers treat it as a no-op.
var errOrderHaltedTick = fmt.Errorf("%w (tick skipped)", ErrOrderRateHalted)

// OrderHalt is the state of the account's order-rate guard.
func (s *SharedAccount) OrderHalt() store.OrderHalt { return s.Guard.State() }

// SubmitGuard is the order-rate guard of the account.
func (s *SharedAccount) SubmitGuard() *SubmitGuard { return s.Guard }

// refusedOrder is an order that ended without reaching the market, with the code the strategy is told.
type refusedOrder struct {
	order ledger.StoredOrder
	code  string
}

// endRefusedPending terminates the pending entries and exits whose order the venue refused (state Rejected) and
// commits one StrategyAcceptedEvent{Rejected: code} per lot, so the robot reports a single typed rejection.
// An exit triggered by a stop/take-profit protection is held for ProtectionRetry and attempted again up to
// ProtectionAttempts times; every other refusal is final, except that a lease refusal ends no exit: it stays
// pending and is planned again by later ticks (lease_hold.go).
func (s *SharedAccount) endRefusedPending(ctx context.Context, refused []refusedOrder, now int64) error {
	definitions, err := s.AccountStore.LoadPendingBook(ctx)
	if err != nil || len(definitions) == 0 {
		return err
	}
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	cfg := s.Guard.Config()
	var records []store.StrategyCheckpoint
	var logged []refusalRecord
	changed := false
	for _, refusal := range refused {
		order, code := refusal.order, refusal.code
		for _, allocation := range order.Intent.Allocations {
			index := -1
			for n := range definitions {
				if definitions[n].Order.Strategy == allocation.Strategy && definitions[n].Order.Lot == allocation.Lot && definitions[n].Instrument.ID == order.Intent.Instrument.ID {
					index = n
				}
			}
			if index < 0 {
				continue
			}
			pending := &definitions[index].Order
			held := pendingLot(snapshot, pending, definitions[index].Instrument.ID).SignedSteps
			final, retried := true, false
			switch allocation.Kind {
			case ledger.EntryIntent:
				if pending.Canceled || pending.Entry.State == ledger.Filled || pending.Entry.State == ledger.Canceled || pending.Entry.State == ledger.Expired {
					continue
				}
				changed = true
				pending.Canceled, pending.Desired = true, held
				pending.Entry.State = ledger.Canceled
				pending.Entry.FilledSteps = ledger.AbsSteps(held)
				pending.Entry.ReservedSteps = 0
				pending.Entry.VenueLimit = nil
			case ledger.ExitIntent:
				if pending.Exit == nil || pending.Exit.State == ledger.Filled || pending.Exit.State == ledger.Canceled || pending.Exit.State == ledger.Expired {
					continue
				}
				if code == RejectEntriesClosed {
					continue // the placement lease holds this exit; nothing about it ended
				}
				// the allocation names the plan's virtual intent, so the protection is told by the exit it armed
				trigger, armed := pending.Protections[string(pending.LastProtection)]
				protection := armed && trigger.ID == pending.Exit.ID
				changed = true
				pending.Exit.State = ledger.Canceled
				pending.Exit.ReservedSteps = 0
				pending.Exit.VenueLimit = nil
				pending.NativeExitOrders = nil
				pending.Desired = held
				if protection && pending.ProtectionRefusals+1 < cfg.ProtectionAttempts {
					// the trigger fires again after the hold; the strategy is told once, with the first refusal
					pending.ProtectionRefusals++
					pending.ProtectionRetryAtMS = now + cfg.ProtectionRetry.Milliseconds()
					pending.ProtectionDone[string(pending.LastProtection)] = false
					retried = true
					final = pending.ProtectionRefusals == 1
					if !final {
						// the strategy was told already; the log names every attempt
						logged = append(logged, refusalRecord{Code: code, Instrument: order.Intent.Instrument.ID, OrderID: order.Intent.ID, Kind: allocation.Kind, retried: true, strategy: allocation.Strategy})
						continue
					}
				}
			default:
				continue
			}
			body, err := json.Marshal(refusalRecord{Code: code, Instrument: order.Intent.Instrument.ID, OrderID: order.Intent.ID, Kind: allocation.Kind, AtMS: now})
			if err != nil {
				return err
			}
			records = append(records, store.StrategyCheckpoint{
				Strategy: allocation.Strategy, Name: "pending-refused:" + string(allocation.Lot) + ":" + string(allocation.Kind), Payload: body,
				Events: []store.StrategyAcceptedEvent{{Strategy: allocation.Strategy, Lot: allocation.Lot, Kind: allocation.Kind, CommandID: "refused-" + order.Intent.ID, AtMS: now, Rejected: code}},
			})
			logged = append(logged, refusalRecord{Code: code, Instrument: order.Intent.Instrument.ID, OrderID: order.Intent.ID, Kind: allocation.Kind, retried: retried, strategy: allocation.Strategy})
		}
	}
	// a repeated refusal of a protection adds no record but still moves its retry state
	if !changed {
		return nil
	}
	book, err := store.PendingBookCheckpoint(definitions)
	if err != nil {
		return err
	}
	err = s.AccountStore.Atomically(ctx, func(ctx context.Context) error {
		if err := s.AccountStore.SaveStrategyCheckpoint(ctx, book.Strategy, book.Name, book.Payload); err != nil {
			return err
		}
		for _, record := range records {
			if err := s.AccountStore.SaveAcceptedCheckpoint(ctx, record); err != nil {
				return err
			}
		}
		return s.AccountStore.NoteExitAlerts(ctx, exitAlerts(logged, now))
	})
	if err != nil {
		return err
	}
	logRefusals(logged)
	return nil
}

// logRefusals reports each refusal recorded by endRefusedPending.
func logRefusals(logged []refusalRecord) {
	for _, r := range logged {
		fields := []zap.Field{zap.String("code", r.Code), zap.String("instrument", r.Instrument), zap.String("order", r.OrderID), zap.String("kind", string(r.Kind))}
		canceled := r.Code == RejectVenueCanceled
		switch {
		case r.Kind == ledger.EntryIntent && canceled:
			log.Warn("execution: an entry order of the robot was cancelled on the exchange; the pending entry ended and is not placed again", fields...)
		case r.Kind == ledger.EntryIntent:
			log.Warn("execution: the venue refused an order; its pending entry ended and is not retried", fields...)
		case r.retried && canceled:
			log.Error("execution: a stop-loss/take-profit order of the robot was cancelled on the exchange; the position is still open and the protection is sent again after a pause", append(fields, alertField())...)
		case r.retried:
			log.Warn("execution: the venue refused a stop-loss/take-profit order; it is sent again after a pause", fields...)
		case canceled:
			log.Error("execution: an exit order of the robot was cancelled on the exchange; the position is still open and this exit is not placed again", append(fields, alertField())...)
		default:
			log.Error("execution: the venue refused an exit order; the position is still open and this exit is not retried", append(fields, alertField())...)
		}
	}
}

// exitAlerts are the refusals that leave a position without its exit order: the cases logged as errors.
func exitAlerts(logged []refusalRecord, now int64) []store.ExitAlert {
	var alerts []store.ExitAlert
	for _, r := range logged {
		if r.Kind == ledger.ExitIntent && (r.Code == RejectVenueCanceled || !r.retried) {
			alerts = append(alerts, store.ExitAlert{AtMS: now, Strategy: r.strategy, Instrument: r.Instrument, OrderID: r.OrderID, Code: r.Code, Retried: r.retried})
		}
	}
	return alerts
}

// noteNativeExitCanceled reports a venue-native stop-loss/take-profit order that somebody else cancelled while its
// position is still open. The protection stays armed and a later round places it again.
func (s *SharedAccount) noteNativeExitCanceled(ctx context.Context, order ledger.StoredOrder) error {
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	var alerts []store.ExitAlert
	for _, allocation := range order.Intent.Allocations {
		open := slices.ContainsFunc(snapshot.Lots, func(lot ledger.VirtualLot) bool {
			return lot.Strategy == allocation.Strategy && lot.ID == allocation.Lot && lot.Instrument.ID == order.Intent.Instrument.ID && lot.SignedSteps != 0
		})
		if allocation.Kind == ledger.ExitIntent && open {
			alerts = append(alerts, store.ExitAlert{AtMS: s.Opts.Timing.WithDefaults().Clock.NowMS(), Strategy: allocation.Strategy,
				Instrument: order.Intent.Instrument.ID, OrderID: order.Intent.ID, Code: RejectVenueCanceled, Retried: true})
		}
	}
	if len(alerts) == 0 {
		return nil
	}
	log.Error("execution: a stop-loss/take-profit order of the robot was cancelled on the exchange; the position is still open and the protection is placed again",
		zap.String("instrument", order.Intent.Instrument.ID), zap.String("order", order.Intent.ID), alertField())
	return s.AccountStore.NoteExitAlerts(ctx, alerts)
}
