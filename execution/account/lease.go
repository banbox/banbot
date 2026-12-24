package account

import (
	"context"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The placement lease of a live bot (internal/botlease) is enforced by the account owner: the entry gate refuses
// new entries (entry_gate.go), every send asks leaseRefusal, and resting entries are cancelled while the lease is
// not valid. Reductions, protection and cancels go on; a superseded process sends nothing at all.

// opensExposure reports an order that may open or add to a position: not a reduction, and not one that only
// carries exits (an exit netted against another strategy can raise the venue position).
func opensExposure(intent ledger.OrderIntent) bool {
	if intent.ReduceOnly || intent.Conditional != nil {
		return false
	}
	for _, allocation := range intent.Allocations {
		if allocation.Kind != ledger.ExitIntent {
			return true
		}
	}
	return len(intent.Allocations) == 0
}

// leaseRefusal is why the lease does not let intent be sent, nil when it does.
func (e *OwnerExecutor) leaseRefusal(intent ledger.OrderIntent) error {
	switch e.Lease.Check().State {
	case botlease.Superseded:
		return botlease.ErrSuperseded
	case botlease.Expired:
		if opensExposure(intent) {
			return ledger.RejectedAt(RejectEntriesClosed, "execution: "+botlease.PausedText+" (lease_expired)", ledger.RejectionScope{Instrument: intent.Instrument.ID, Kind: ledger.EntryIntent})
		}
	}
	return nil
}

// CancelLeaseEntries cancels the resting entry orders while the lease is expired. An order whose outcome is not
// known yet is left to recovery and cancelled by a later call.
func (s *SharedAccount) CancelLeaseEntries(ctx context.Context, now int64) error {
	if s.Executor.Lease.Check().State != botlease.Expired {
		return nil
	}
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	orders := append([]ledger.StoredOrder(nil), snapshot.Orders...)
	sort.Slice(orders, func(i, j int) bool { return orders[i].Intent.ID < orders[j].Intent.ID })
	var failed []string
	for _, order := range orders {
		switch order.State {
		case ledger.OrderFilled, ledger.OrderCanceled, ledger.OrderRejected, ledger.OrderUnknown, ledger.OrderSending:
			continue
		}
		if !opensExposure(order.Intent) {
			continue
		}
		log.Warn(botlease.PausedText+"; cancelling a resting entry order", zap.String("order", order.Intent.ID))
		if err := s.executorFor(ctx).Cancel(order.Intent.ID, now); err != nil {
			failed = append(failed, order.Intent.ID+": "+err.Error())
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("execution: cancel resting entries: %v", failed)
	}
	return nil
}

// enforceLease runs on every tick of the report worker, also while venue reads are paused.
func (w *reportWorker) enforceLease() {
	if w.service.Executor.Lease.Check().State != botlease.Expired {
		return
	}
	if err := w.borrow.Use(func(s *SharedAccount) error { return s.CancelLeaseEntries(w.ctx, w.timing.Clock.NowMS()) }); err != nil {
		log.Warn("lease: resting entries not cancelled yet", zap.Error(err))
	}
}
