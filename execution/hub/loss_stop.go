package hub

import (
	"context"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// SetLossStopPolicy installs the loss circuit breaker of a registered account.
func (h *Hub) SetLossStopPolicy(ctx context.Context, key ledger.AccountKey, policy store.LossStopPolicy) error {
	return h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		return account.SetLossStopPolicy(ctx, policy)
	})
}

// LossStopStatus observes and returns the loss circuit breaker of an account
// at the owner's clock.
func (h *Hub) LossStopStatus(ctx context.Context, key ledger.AccountKey) (store.LossStopStatus, error) {
	var status store.LossStopStatus
	err := h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		var err error
		status, err = account.LossStopStatus(ctx, time.Now().UnixMilli())
		return err
	})
	return status, err
}
