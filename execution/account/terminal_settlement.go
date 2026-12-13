package account

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

func (b *SharedAccountBorrow) TerminalSettled(ctx context.Context, instrument ledger.Instrument) (bool, error) {
	var settled bool
	err := b.Use(func(s *SharedAccount) error {
		var err error
		settled, err = s.AccountStore.TerminalSettled(ctx, instrument)
		return err
	})
	return settled, err
}

// ApplyTerminalSettlement owns the ledger and paper mutation under the same account
// serialization boundary. Durable paper commits the venue journal and ledger
// together; ordinary backtests retain their process-local behavior.
func (b *SharedAccountBorrow) ApplyTerminalSettlement(event store.TerminalSettlement) (bool, error) {
	var applied bool
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
			paper, ok := AsSimulated(s.Opts.Adapter)
			if !ok {
				return errors.New("execution: cash terminal instruments require a paper adapter")
			}
			var err error
			applied, err = paper.ApplyTerminalSettlementWith(ctx, event, func(cash dnum.Dec, steps int64) error {
				snapshot, err := s.AccountStore.Snapshot(ctx)
				if err != nil {
					return err
				}
				actualSteps := int64(0)
				for _, position := range snapshot.ActualPositions {
					if position.Instrument.ID == event.Instrument.ID {
						actualSteps = position.SignedSteps
					}
				}
				if actualSteps != steps || !snapshot.AccountSettledCash.Equal(cash) {
					return errors.New("execution: terminal settlement requires reconciled paper cash and actual quantities")
				}
				return nil
			}, func(ctx context.Context) (bool, error) {
				return s.AccountStore.ApplyTerminalSettlement(ctx, event)
			})
			return err
		})
	})
	if err == nil && applied {
		b.service.NotifyCommitted()
	}
	return applied && err == nil, err
}
