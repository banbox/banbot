package hub

import (
	"context"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

// UnfreezeRisk lifts the risk freeze of a registered account (see SharedAccountBorrow.Unfreeze).
func (h *Hub) UnfreezeRisk(ctx context.Context, key ledger.AccountKey, by string) error {
	return h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		return account.Unfreeze(ctx, by)
	})
}
