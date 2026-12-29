package hub

import (
	"context"
	"encoding/json"

	"github.com/banbox/banbot/core"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

// UnfreezeRisk lifts the risk freeze of a registered account (see SharedAccountBorrow.Unfreeze).
func (h *Hub) UnfreezeRisk(ctx context.Context, key ledger.AccountKey, by string) error {
	return h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		return account.Unfreeze(ctx, by)
	})
}

// AlignExchange previews (apply false) or performs the alignment of a registered account's ledger with the
// exchange (see SharedAccountBorrow.PreviewAlignment and ApplyAlignment); by names the operator.
func (h *Hub) AlignExchange(ctx context.Context, key ledger.AccountKey, apply bool, digest, by string) (out account.Alignment, err error) {
	err = h.Use(ctx, key, func(borrow *account.SharedAccountBorrow) error {
		if apply {
			out, err = borrow.ApplyAlignment(ctx, digest, by)
		} else {
			out, err = borrow.PreviewAlignment(ctx)
		}
		return err
	})
	return out, err
}

// ReadExchangeData reads what the exchange holds about a registered account (see account.ExchangeDataReader).
func (h *Hub) ReadExchangeData(ctx context.Context, key ledger.AccountKey, request core.ExchangeDataRequest) (out json.RawMessage, err error) {
	err = h.Use(ctx, key, func(borrow *account.SharedAccountBorrow) error {
		out, err = borrow.ReadExchangeData(ctx, request)
		return err
	})
	return out, err
}
