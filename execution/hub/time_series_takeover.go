package hub

import (
	"context"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

func (h *Hub) BindTimeSeriesTakeover(ctx context.Context, key ledger.AccountKey, binding account.TimeSeriesTakeoverBinding) error {
	return h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		return account.BindTimeSeriesTakeover(ctx, binding)
	})
}
