package execution

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// A venue refusal ends the pending entry or exit that planned the order (submit_policy.go). Without it the
// autonomous tick would plan the unmet target again on its next beat and send a new order every time: the
// refusal is final for that request, the strategy hears about it once and decides what to do next.

// RejectOrderHalted is the code of a command refused while the account's order-rate guard is tripped.
const RejectOrderHalted = "order_halted"

// refusalRecord is the audit payload kept with the terminated lot.
type refusalRecord struct {
	Code       string
	Instrument string
	OrderID    string
	Kind       IntentKind
	AtMS       int64
}

// orderRefusalCode is the venue refusal code the order was rejected with (the result of its last attempt).
func (s *Store) orderRefusalCode(ctx context.Context, order StoredOrder) string {
	attempts, err := s.OrderAttempts(ctx, order.Intent.ID)
	if err == nil {
		for i := len(attempts) - 1; i >= 0; i-- {
			if attempts[i].Phase == AttemptResult {
				if code, found := strings.CutPrefix(attempts[i].Result, string(OrderRejected)+":"); found && code != "" {
					return code
				}
			}
		}
	}
	return RejectVenueRefused
}

// requireSending refuses new commands and ticks while the order-rate guard of the account is tripped. Nothing is
// committed before this check, so a refused command leaves no pending definition behind.
func (s *SharedAccount) requireSending(command bool) error {
	if s.guard == nil || !s.guard.State().Halted {
		return nil
	}
	if command {
		return &RejectedError{Code: RejectOrderHalted, Err: ErrOrderRateHalted}
	}
	return errOrderHaltedTick
}

// errOrderHaltedTick marks a tick that planned nothing because sending is halted; callers treat it as a no-op.
var errOrderHaltedTick = fmt.Errorf("%w (tick skipped)", ErrOrderRateHalted)

// OrderHalt is the state of the account's order-rate guard.
func (s *SharedAccount) OrderHalt() OrderHalt { return s.guard.State() }

// ResetOrderHalt clears a tripped order-rate guard (an operator action after the cause was fixed).
func (s *SharedAccount) ResetOrderHalt() { s.guard.Reset() }

// SubmitGuard is the order-rate guard of the account.
func (s *SharedAccount) SubmitGuard() *SubmitGuard { return s.guard }

// refusedOrder is an order that ended without reaching the market, with the code the strategy is told.
type refusedOrder struct {
	order StoredOrder
	code  string
}

// endRefusedPending terminates the pending entries and exits whose order the venue refused (state Rejected) and
// commits one StrategyAcceptedEvent{Rejected: code} per lot, so the robot reports a single typed rejection.
// An exit triggered by a stop/take-profit protection is held for ProtectionRetry and attempted again up to
// ProtectionAttempts times; every other refusal is final.
func (s *SharedAccount) endRefusedPending(ctx context.Context, refused []refusedOrder, now int64) error {
	definitions, err := s.store.LoadPendingBook(ctx)
	if err != nil || len(definitions) == 0 {
		return err
	}
	snapshot, err := s.store.Snapshot(ctx)
	if err != nil {
		return err
	}
	cfg := s.guard.Config()
	var records []StrategyCheckpoint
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
			case EntryIntent:
				if pending.Canceled || pending.Entry.State == Filled || pending.Entry.State == Canceled || pending.Entry.State == Expired {
					continue
				}
				pending.Canceled, pending.Desired = true, held
				pending.Entry.State = Canceled
				pending.Entry.FilledSteps = absSteps(held)
				pending.Entry.ReservedSteps = 0
				pending.Entry.VenueLimit = nil
			case ExitIntent:
				if pending.Exit == nil || pending.Exit.State == Filled || pending.Exit.State == Canceled || pending.Exit.State == Expired {
					continue
				}
				protection := pending.LastProtection != "" && pending.Exit.ID == allocation.IntentID
				pending.Exit.State = Canceled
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
			records = append(records, StrategyCheckpoint{
				Strategy: allocation.Strategy, Name: "pending-refused:" + string(allocation.Lot) + ":" + string(allocation.Kind), Payload: body,
				Events: []StrategyAcceptedEvent{{Strategy: allocation.Strategy, Lot: allocation.Lot, Kind: allocation.Kind, CommandID: "refused-" + order.Intent.ID, AtMS: now, Rejected: code}},
			})
			logged = append(logged, refusalRecord{Code: code, Instrument: order.Intent.Instrument.ID, OrderID: order.Intent.ID, Kind: allocation.Kind})
		}
	}
	if len(records) == 0 {
		return nil
	}
	book, err := PendingBookCheckpoint(definitions)
	if err != nil {
		return err
	}
	err = s.store.atomically(ctx, func(ctx context.Context) error {
		if err := s.store.SaveStrategyCheckpoint(ctx, book.Strategy, book.Name, book.Payload); err != nil {
			return err
		}
		for _, record := range records {
			if err := s.store.saveAcceptedCheckpoint(ctx, record); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, r := range logged {
		log.Warn("execution: the venue refused an order; its pending entry/exit ended and is not retried", zap.String("code", r.Code), zap.String("instrument", r.Instrument), zap.String("order", r.OrderID), zap.String("kind", string(r.Kind)))
	}
	return nil
}
