package account

import (
	"context"
	"encoding/json"
	"fmt"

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
// ProtectionAttempts times; every other refusal is final.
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
			final := true
			switch allocation.Kind {
			case ledger.EntryIntent:
				if pending.Canceled || pending.Entry.State == ledger.Filled || pending.Entry.State == ledger.Canceled || pending.Entry.State == ledger.Expired {
					continue
				}
				pending.Canceled, pending.Desired = true, held
				pending.Entry.State = ledger.Canceled
				pending.Entry.FilledSteps = ledger.AbsSteps(held)
				pending.Entry.ReservedSteps = 0
				pending.Entry.VenueLimit = nil
			case ledger.ExitIntent:
				if pending.Exit == nil || pending.Exit.State == ledger.Filled || pending.Exit.State == ledger.Canceled || pending.Exit.State == ledger.Expired {
					continue
				}
				protection := pending.LastProtection != "" && pending.Exit.ID == allocation.IntentID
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
					final = pending.ProtectionRefusals == 1
					if !final {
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
			logged = append(logged, refusalRecord{Code: code, Instrument: order.Intent.Instrument.ID, OrderID: order.Intent.ID, Kind: allocation.Kind})
		}
	}
	if len(records) == 0 {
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
		return nil
	})
	if err != nil {
		return err
	}
	for _, r := range logged {
		msg := "execution: the venue refused an order; its pending entry/exit ended and is not retried"
		if r.Code == RejectVenueCanceled {
			msg = "execution: an order of the robot was cancelled on the exchange; its pending entry/exit ended and is not placed again"
		}
		log.Warn(msg, zap.String("code", r.Code), zap.String("instrument", r.Instrument), zap.String("order", r.OrderID), zap.String("kind", string(r.Kind)))
	}
	return nil
}
