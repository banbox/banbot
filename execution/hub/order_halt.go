package hub

import (
	"context"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// OrderHaltStatus is the halted state of an account's order-rate guard (the Hub calls it for its accounts).
func (h *Hub) OrderHaltStatus(ctx context.Context, key ledger.AccountKey) (store.OrderHalt, error) {
	var halt store.OrderHalt
	err := h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		halt = account.Service().OrderHalt()
		return nil
	})
	return halt, err
}

// ResetOrderHalt resets the order halt of a registered account (see SharedAccount.ResetOrderHalt).
func (h *Hub) ResetOrderHalt(ctx context.Context, key ledger.AccountKey, by string) error {
	return h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		return account.Service().ResetOrderHalt(ctx, by)
	})
}
