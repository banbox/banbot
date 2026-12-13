package account

import (
	"context"

	"github.com/banbox/banbot/execution/store"
)

// Exposure reads the account's holding of an instrument per direction (Store.Exposure).
func (b *SharedAccountBorrow) Exposure(ctx context.Context, instrument string) (store.InstrumentExposure, error) {
	var out store.InstrumentExposure
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var err error
			out, err = s.AccountStore.Exposure(ownerCtx, instrument)
			return err
		})
	})
	return out, err
}
