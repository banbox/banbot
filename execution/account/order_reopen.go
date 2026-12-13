package account

import (
	"context"

	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// ReopenRejectedOrder runs the reopen as owner work: the sender token is checked and the call is serialized
// with the account's other local writes. Reconciling the reopened order (OwnerExecutor.Recover, the private
// report worker) is a separate, explicit step.
func (e *OwnerExecutor) ReopenRejectedOrder(cmd store.OrderReopen) (bool, error) {
	var reopened bool
	err := e.local(func(ctx context.Context) error {
		var err error
		reopened, err = e.Store.ReopenRejectedOrder(ctx, cmd)
		return err
	})
	return reopened, err
}

// ReopenRejectedOrder is the account's operator command (Hub route order-reopen).
func (s *SharedAccount) ReopenRejectedOrder(ctx context.Context, cmd store.OrderReopen) (bool, error) {
	reopened, err := s.executorFor(ctx).ReopenRejectedOrder(cmd)
	if reopened {
		log.Warn("execution: a rejected order was reopened", zap.String("account", s.Owner.Token().Key.Account), zap.String("order", cmd.OrderID), zap.String("by", cmd.By), zap.String("evidence", cmd.Evidence))
	}
	return reopened, err
}
