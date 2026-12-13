package account

import (
	"context"

	"github.com/banbox/banbot/execution/store"
)

// Archive before releasing this borrow. File work joins the process's owner
// boundary and observes caller, borrower and process cancellation.
func (b *SharedAccountBorrow) ArchiveCommittedEvents(ctx context.Context, directory string, fromExclusive int64, chunkEvents int) (store.CommittedArchiveManifest, error) {
	var manifest store.CommittedArchiveManifest
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			operationCtx, cancel := context.WithCancel(ownerCtx)
			stopBorrow := context.AfterFunc(b.Ctx, cancel)
			stopCaller := context.AfterFunc(ctx, cancel)
			defer func() { stopBorrow(); stopCaller(); cancel() }()
			if b.Ctx.Err() != nil || ctx.Err() != nil {
				cancel()
			}
			var err error
			manifest, err = s.AccountStore.ArchiveCommittedEvents(operationCtx, directory, fromExclusive, chunkEvents)
			return err
		})
	})
	return manifest, err
}
