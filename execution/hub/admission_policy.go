package hub

import (
	"context"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// SetAdmissionPolicy registers one registrant's admission limits on an account.
func (h *Hub) SetAdmissionPolicy(ctx context.Context, key ledger.AccountKey, registrant string, policy store.AdmissionPolicy) error {
	return h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		return account.SetAdmissionPolicy(ctx, registrant, policy)
	})
}

// AdmissionStatus returns the account admission state.
func (h *Hub) AdmissionStatus(ctx context.Context, key ledger.AccountKey) (store.AdmissionStatus, error) {
	var status store.AdmissionStatus
	err := h.Use(ctx, key, func(account *account.SharedAccountBorrow) error {
		var err error
		status, err = account.AdmissionStatus(ctx)
		return err
	})
	return status, err
}
