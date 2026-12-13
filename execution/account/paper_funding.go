package account

import (
	"context"
	"errors"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


// PaperFundingObservation identifies the source fact, independent of the lots
// held by whichever strategy happens to observe it next.
type PaperFundingObservation struct {
	ID                string
	Instrument        ledger.Instrument
	Mark, Rate        dnum.Dec
	AtMS, AvailableAt int64
}


// ApplyPaperFunding freezes attribution and changes simulated venue cash once,
// under the same account gate used for fills. The durable source payload keeps
// duplicate validation valid after positions change or history becomes cold.
func (b *SharedAccountBorrow) ApplyPaperFunding(callerCtx context.Context, event PaperFundingObservation, now int64) (bool, error) {
	if err := event.Instrument.Validate(); err != nil {
		return false, err
	}
	if !ledger.CanonicalID(event.ID) || !event.Instrument.HasPerpetualFunding() || !event.Mark.IsPositive() || event.AtMS < 0 || event.AtMS != now || event.AvailableAt < event.AtMS || event.AvailableAt > now {
		return false, errors.New("execution: invalid/unavailable paper funding observation")
	}
	applied := false
	err := b.Use(func(s *SharedAccount) error {
		paper, ok := AsSimulated(s.Opts.Adapter)
		if !ok {
			return errors.New("execution: paper funding requires a simulated account")
		}
		return s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
			ctx, done := JoinedOperationContext(ctx, callerCtx)
			defer done()
			snap, err := s.AccountStore.Snapshot(ctx)
			if err != nil {
				return err
			}
			body, err := ledger.Payload(event)
			if err != nil {
				return err
			}
			expectedInstrument, err := ledger.Payload(event.Instrument)
			if err != nil {
				return err
			}
			applied, err = paper.ApplyFundingWith(ctx, func(ctx context.Context, delta *dnum.Dec) (bool, error) {
				applied := false
				err := s.AccountStore.Commit(ctx, func(tx *store.StoreTxn) error {
					fresh, err := s.AccountStore.RecordEvent(tx, event.ID, "PaperFunding", body)
					if err != nil || !fresh {
						return err
					}
					virtual, actual := dnum.Zero, dnum.Zero
					byStrategy := map[ledger.StrategyID]dnum.Dec{}
					for _, lot := range snap.ExternalPositions {
						if lot.Instrument.ID == event.Instrument.ID && lot.SignedSteps != 0 {
							return errors.New("execution: external funding exposure requires reconciliation")
						}
					}
					for _, lot := range snap.ActualPositions {
						if lot.Instrument.ID == event.Instrument.ID {
							actual = actual.Add(dnum.NewFromInt(lot.SignedSteps))
						}
					}
					for _, lot := range snap.Lots {
						if lot.Instrument.ID != event.Instrument.ID {
							continue
						}
						instrumentBody, err := ledger.Payload(lot.Instrument)
						if err != nil {
							return err
						}
						if instrumentBody != expectedInstrument {
							return errors.New("execution: funding instrument revision mismatch")
						}
						virtual = virtual.Add(dnum.NewFromInt(lot.SignedSteps))
						amount := event.Instrument.Notional(lot.SignedSteps, event.Mark).Mul(event.Rate).Neg().Round(event.Instrument.MoneyScale)
						byStrategy[lot.Strategy] = byStrategy[lot.Strategy].Add(amount)
						*delta = delta.Add(amount)
					}
					if !virtual.Equal(actual) {
						return errors.New("execution: unassigned funding exposure requires reconciliation")
					}
					if len(byStrategy) == 0 {
						byStrategy[""] = dnum.Zero
					}
					ids := make([]string, 0, len(byStrategy))
					for id := range byStrategy {
						ids = append(ids, string(id))
					}
					sort.Strings(ids)
					for _, id := range ids {
						strategy := ledger.StrategyID(id)
						amount := byStrategy[strategy]
						if err := s.AccountStore.AddCash(tx, strategy, amount); err != nil {
							return err
						}
						if err := s.AccountStore.AddStrategyTotals(tx, strategy, dnum.Zero, amount); err != nil {
							return err
						}
						if err := s.AccountStore.Ledger(tx, ledger.LedgerEntry{EventID: event.ID, Kind: string(ledger.Funding), Strategy: strategy, CashDelta: amount, AtMS: event.AtMS}); err != nil {
							return err
						}
					}
					if err := s.AccountStore.CommitAccountEvent(tx, event.ID, *delta, nil); err != nil {
						return err
					}
					applied = true
					return nil
				})
				return applied, err
			})
			return err
		})
	})
	if err == nil && applied {
		b.service.NotifyCommitted()
	}
	return applied && err == nil, err
}
