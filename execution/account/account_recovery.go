package account

import (
	"context"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


// RefreshWorkingOrders repairs missed stream updates without repeatedly
// querying settled history. Startup still verifies the complete durable history.
// Expired resting orders are canceled and their final cumulative fills recovered.
func (b *SharedAccountBorrow) RefreshWorkingOrders(ctx context.Context, now int64) error {
	return b.Use(func(s *SharedAccount) error {
		s.Ready = false
		operationCtx, done := JoinedOperationContext(b.Ctx, ctx)
		defer done()
		snapshot, err := s.AccountStore.Snapshot(operationCtx)
		if err != nil {
			return err
		}
		executor := s.executorFor(operationCtx)
		for _, order := range snapshot.Orders {
			if order.State == ledger.OrderPrepared {
				continue
			}
			if err := executor.Recover(order.Intent.ID); err != nil {
				return err
			}
			current, err := s.AccountStore.Order(operationCtx, order.Intent.ID)
			if err != nil {
				return err
			}
			if store.TerminalOrder(string(current.State)) {
				continue
			}
			plan, err := s.AccountStore.Plan(operationCtx, current.Intent.PlanID)
			if err != nil {
				return err
			}
			expired := now >= plan.ExpiresMS
			for _, allocation := range current.Intent.Allocations {
				intent, err := s.AccountStore.Intent(operationCtx, allocation.IntentID)
				if err != nil {
					return err
				}
				expired = expired || intent.State == ledger.Expired || intent.State == ledger.Canceled || intent.Conditions.ExpiresAtMS > 0 && now >= intent.Conditions.ExpiresAtMS
			}
			if expired {
				if err := executor.Cancel(current.Intent.ID, now); err != nil {
					return err
				}
			}
		}
		return nil
	})
}
