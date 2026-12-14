package account

import (
	"context"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/store"
)

// SetLossStopPolicy installs or replaces the account loss circuit breaker. An
// active pause survives a policy change; samples restart when windows change.
func (b *SharedAccountBorrow) SetLossStopPolicy(ctx context.Context, policy store.LossStopPolicy) error {
	if err := policy.Validate(); err != nil {
		return err
	}
	return b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			ownerCtx, done := JoinedOperationContext(ownerCtx, b.Ctx)
			defer done()
			ownerCtx, doneCaller := JoinedOperationContext(ownerCtx, ctx)
			defer doneCaller()
			state, err := s.AccountStore.LossStopState(ownerCtx)
			if err != nil {
				return err
			}
			if state.Policy.Equal(policy) {
				return nil
			}
			state.Policy, state.Samples = policy, nil
			if err := s.AccountStore.SaveLossStopState(ownerCtx, state); err != nil {
				return err
			}
			s.Executor.Gate.setPause(state.LossStopStatus)
			return nil
		})
	})
}

// LossStopStatus observes current account equity against the breaker and
// returns its durable state. When equity cannot be valued right now (a mark is
// missing or stale) the observation is skipped and the stored state returned:
// an unavailable quote neither trips nor clears the breaker.
func (b *SharedAccountBorrow) LossStopStatus(ctx context.Context, now int64) (store.LossStopStatus, error) {
	var status store.LossStopStatus
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			ownerCtx, done := JoinedOperationContext(ownerCtx, b.Ctx)
			defer done()
			ownerCtx, doneCaller := JoinedOperationContext(ownerCtx, ctx)
			defer doneCaller()
			state, err := s.AccountStore.LossStopState(ownerCtx)
			if err != nil {
				return err
			}
			status = state.LossStopStatus
			maintenance := s.simulatedMaintenance()
			if !state.Policy.Enabled() && !maintenance {
				return nil
			}
			snapshot, marks, equity, ok, err := s.markedValue(ownerCtx, now)
			if err != nil || !ok {
				return err
			}
			changed := false
			if maintenance {
				changed = observeMaintenance(&state, snapshot, marks, equity, s.AccountStore.BoundByID, now)
			}
			if state.Policy.Enabled() && state.Observe(now, equity) {
				changed = true
			}
			if !changed {
				status = state.LossStopStatus
				return nil
			}
			if err := s.AccountStore.SaveLossStopState(ownerCtx, state); err != nil {
				return err
			}
			s.Executor.Gate.setPause(state.LossStopStatus)
			status = state.LossStopStatus
			return nil
		})
	})
	return status, err
}

// markedEquity values the account at visible midpoints. ok is false when any
// open position has no usable mark at now.
func (s *SharedAccount) markedEquity(ctx context.Context, now int64) (dnum.Dec, bool, error) {
	_, _, equity, ok, err := s.markedValue(ctx, now)
	return equity, ok, err
}

// markedValue is markedEquity with the snapshot and the marks it used.
func (s *SharedAccount) markedValue(ctx context.Context, now int64) (ledger.AccountSnapshot, map[string]dnum.Dec, dnum.Dec, bool, error) {
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return snapshot, nil, dnum.Zero, false, err
	}
	marks := make(map[string]dnum.Dec)
	for _, position := range snapshot.ActualPositions {
		id := position.Instrument.ID
		if position.SignedSteps == 0 {
			continue
		}
		if _, seen := marks[id]; seen {
			continue
		}
		market, ok := s.Markets[id]
		if !ok || !store.SameAccountInstrument(market.Instrument, position.Instrument) {
			return snapshot, marks, dnum.Zero, false, nil
		}
		q, err := market.Quote(ctx, id, now)
		if err != nil {
			return snapshot, marks, dnum.Zero, false, nil
		}
		at := now
		if market.clock != nil {
			at = max(at, market.clock())
		}
		if !q.Bid.IsPositive() || q.Ask.LessThan(q.Bid) || q.AtMS <= 0 || q.AtMS > q.ReceivedMS || q.ReceivedMS > at || q.ValidUntilMS <= at {
			return snapshot, marks, dnum.Zero, false, nil
		}
		marks[id] = q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2))
	}
	equity, err := snapshot.Equity(marks)
	if err != nil {
		return snapshot, marks, dnum.Zero, false, nil
	}
	return snapshot, marks, equity, true, nil
}
