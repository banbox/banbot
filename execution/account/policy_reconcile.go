package account

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


// CancelPolicyEntriesContext settles obsolete increasing orders before the
// policy freezes an absolute-quantity exit anchor. A shared real order is
// canceled at the owner, then untouched strategy targets are rebuilt together
// with this strategy's final confirmed holdings, including any late fills.
func (b *SharedAccountBorrow) CancelPolicyEntriesContext(callerCtx context.Context, strategy ledger.StrategyID, instruments []string, now int64) error {
	return b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, callerCtx)
		defer done()
		return s.CancelPolicyEntries(ctx, strategy, instruments, now)
	})
}


func (s *SharedAccount) CancelPolicyEntries(ctx context.Context, strategy ledger.StrategyID, instruments []string, now int64) error {
	selected := map[string]bool{}
	for _, id := range instruments {
		selected[id] = true
	}
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	var ids []string
	for _, order := range snapshot.Orders {
		if !selected[order.Intent.Instrument.ID] {
			continue
		}
		cancel := false
		for _, a := range order.Intent.Allocations {
			if a.Strategy == strategy && a.Kind == ledger.EntryIntent && a.Steps > order.AllocationFilled[a.ID] {
				cancel = true
			}
		}
		if !cancel {
			continue
		}
		ids = append(ids, order.Intent.ID)
	}
	for _, id := range ids {
		if err := s.executorFor(ctx).Cancel(id, now); err != nil {
			return err
		}
	}
	plan, err := s.AccountStore.LatestPlan(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	err = s.executorFor(ctx).local(func(ctx context.Context) error {
		return s.AccountStore.Atomically(ctx, func(ctx context.Context) error {
			for _, old := range plan.Intents {
				if old.Strategy != strategy || old.Kind != ledger.EntryIntent || !selected[old.Instrument] {
					continue
				}
				current, err := s.AccountStore.Intent(ctx, old.ID)
				if err != nil {
					return err
				}
				if current.State == ledger.Filled || current.State == ledger.Canceled || current.State == ledger.Expired {
					continue
				}
				if current.ReservedSteps > 0 {
					return errors.New("execution: increasing reservation still requires reconciliation")
				}
				if err := current.Cancel(); err != nil {
					return err
				}
				body, err := ledger.Payload(current)
				if err != nil {
					return err
				}
				if err := s.AccountStore.Commit(ctx, func(tx *store.StoreTxn) error {
					err := tx.Repo.SetIntentRuntime(string(current.ID), body)
					return err
				}); err != nil {
					return err
				}
			}
			return nil
		})
	})
	if err != nil {
		return err
	}
	final, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	request := StrategyRebalance{Strategy: strategy, PlanID: "policy-reconcile:" + ledger.RebalanceID(strategy, selected, final.Checkpoint, now), DecisionMS: now, ExpiresMS: int64(^uint64(0) >> 1), Mode: StrategyTargetsPatch}
	instrumentIDs := make([]string, 0, len(selected))
	for id := range selected {
		instrumentIDs = append(instrumentIDs, id)
	}
	sort.Strings(instrumentIDs)
	for _, id := range instrumentIDs {
		market, ok := s.Markets[id]
		if !ok {
			return errors.New("execution: policy reconciliation quote provider missing")
		}
		quote, err := s.ReadQuote(ctx, id, now)
		if err != nil {
			return err
		}
		request.ExpiresMS = min(request.ExpiresMS, quote.ValidUntilMS)
		input := ledger.InstrumentRebalance{Instrument: market.Instrument, Quote: quote}
		lots := map[ledger.VirtualLotID]int64{}
		for _, target := range plan.Targets {
			if target.Strategy == strategy && target.Instrument == id {
				lots[target.Lot] = 0
			}
		}
		for _, lot := range final.Lots {
			if lot.Strategy == strategy && lot.Instrument.ID == id {
				lots[lot.ID] = lot.SignedSteps
			}
		}
		for lot, steps := range lots {
			input.Targets = append(input.Targets, ledger.ExecutableTarget{Strategy: strategy, Lot: lot, SignedSteps: steps})
		}
		sort.Slice(input.Targets, func(i, j int) bool { return input.Targets[i].Lot < input.Targets[j].Lot })
		request.Requests = append(request.Requests, input)
	}
	if request.ExpiresMS <= now {
		return fmt.Errorf("execution: policy reconciliation quote expired at %d", request.ExpiresMS)
	}
	prepared, err := s.prepareStrategy(request, ctx)
	if err != nil {
		return err
	}
	return s.sendPreparedRebalance(prepared, now, ctx)
}
