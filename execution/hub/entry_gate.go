package hub

import (
	"context"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// EntryGateStatus is the merged entry gate of a registered account (see account.SharedAccount.EntryGateStatus).
func (h *Hub) EntryGateStatus(ctx context.Context, key ledger.AccountKey) (store.EntryGateStatus, error) {
	var status store.EntryGateStatus
	err := h.Use(ctx, key, func(b *account.SharedAccountBorrow) error {
		var err error
		status, err = b.Service().EntryGateStatus(ctx)
		return err
	})
	return status, err
}

// SetEntryGate closes or opens the operator entry gate of a registered account.
func (h *Hub) SetEntryGate(ctx context.Context, key ledger.AccountKey, closed bool, by, note string) (store.EntryGateStatus, error) {
	var status store.EntryGateStatus
	err := h.Use(ctx, key, func(b *account.SharedAccountBorrow) error {
		var err error
		status, err = b.Service().SetEntryGate(ctx, closed, by, note)
		return err
	})
	return status, err
}
