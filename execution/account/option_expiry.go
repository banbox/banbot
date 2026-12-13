package account

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

func (b *SharedAccountBorrow) OptionSettled(ctx context.Context, instrument ledger.Instrument) (bool, error) {
	var settled bool
	err := b.Use(func(s *SharedAccount) error {
		var err error
		settled, err = s.AccountStore.OptionSettled(ctx, instrument)
		return err
	})
	return settled, err
}

// ApplyOptionExpiry owns the ledger and paper mutation under the same account
// serialization boundary. Durable paper commits the venue journal and ledger
// together; ordinary backtests retain their process-local behavior.
func (b *SharedAccountBorrow) ApplyOptionExpiry(event store.OptionExpiry) (bool, error) {
	var applied bool
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
			paper, ok := AsSimulated(s.Opts.Adapter)
			if !ok {
				return errors.New("execution: cash options require a paper adapter")
			}
			var err error
			applied, err = paper.ApplyOptionExpiryWith(ctx, event, func(ctx context.Context) (bool, error) {
				return s.AccountStore.ApplyOptionExpiry(ctx, event)
			})
			return err
		})
	})
	if err == nil && applied {
		b.service.NotifyCommitted()
	}
	return applied && err == nil, err
}
