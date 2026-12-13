package account

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
)

// SubmitEligible persists a combined plan and frozen eligible allocations under
// the owner, then performs its first durable send. Send rechecks plan validity
// after this local phase, so a concurrent replacement cannot emit an old plan.
func (e *OwnerExecutor) SubmitEligible(plan ledger.Plan, order ledger.OrderIntent, nowMS int64) error {
	if err := e.local(func(ctx context.Context) error {
		if order.PostOnly && !e.Adapter.Capabilities().PostOnly {
			return errors.New("execution: adapter does not prove post-only support")
		}
		if err := e.Store.SavePlan(ctx, plan); err != nil {
			return err
		}
		return e.Store.PrepareOrder(ctx, order, nowMS)
	}); err != nil {
		return err
	}
	return e.Send(order.ID, nowMS)
}
