package account

import (
	"context"

	"github.com/banbox/banbot/execution/store"
)

func (b *SharedAccountBorrow) AttributeExternal(request store.ExternalAttribution) (bool, error) {
	var applied bool
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
			var err error
			applied, err = s.AccountStore.AttributeExternal(ctx, request)
			return err
		})
	})
	if err == nil && applied {
		b.service.NotifyCommitted()
	}
	return applied, err
}
