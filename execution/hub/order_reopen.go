package hub

import (
	"context"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// ReopenRejectedOrder reopens a rejected order of a registered account (see SharedAccount.ReopenRejectedOrder).
func (h *Hub) ReopenRejectedOrder(ctx context.Context, key ledger.AccountKey, cmd store.OrderReopen) (bool, error) {
	var reopened bool
	err := h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		var err error
		reopened, err = account.Service().ReopenRejectedOrder(ctx, cmd)
		return err
	})
	return reopened, err
}
