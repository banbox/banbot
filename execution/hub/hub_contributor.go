package hub

import (
	"context"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

func (h *Hub) RegisterContributor(ctx context.Context, key ledger.AccountKey, request account.HubContributorRegistration) error {
	return h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		return account.RegisterContributor(ctx, request, time.Now().UnixMilli())
	})
}
