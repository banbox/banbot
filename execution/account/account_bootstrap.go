package account

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)


// BootstrapCapital imports settled cash and explicit strategy allocations in
// one transaction. Restart never repeats allocations or adopts manual exposure.
func (b *SharedAccountBorrow) BootstrapCapital(caller context.Context, capital map[ledger.StrategyID]dnum.Dec, now int64) error {
	return b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			ctx, done := JoinedOperationContext(ownerCtx, caller)
			defer done()
			ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			local, err := s.AccountStore.Snapshot(ctx)
			if err != nil || local.Checkpoint != 0 {
				return err
			}
			if !s.Opts.AuthoritativeSnapshot {
				return errors.New("execution: capital bootstrap requires authoritative account inventory")
			}
			venue, err := s.Opts.Adapter.Snapshot(ctx)
			if err != nil {
				return err
			}
			if len(venue.OpenOrders) != 0 || len(venue.Fills) != 0 {
				return errors.New("execution: capital bootstrap refuses existing venue orders or fills")
			}
			for _, steps := range venue.Positions {
				if steps != 0 {
					return errors.New("execution: capital bootstrap refuses existing venue positions")
				}
			}
			cash, err := dnum.NewFromString(venue.Cash)
			if err != nil || !cash.IsPositive() || len(capital) == 0 {
				return errors.New("execution: positive settled cash and explicit strategy capital required")
			}
			var ids []string
			total := dnum.Zero
			for id, amount := range capital {
				if !ledger.CanonicalID(string(id)) || !amount.IsPositive() {
					return errors.New("execution: invalid strategy capital allocation")
				}
				ids = append(ids, string(id))
				total = total.Add(amount)
			}
			if total.GreaterThan(cash) {
				return errors.New("execution: strategy capital exceeds actual settled cash")
			}
			sort.Strings(ids)
			postings := []ledger.CashPosting{{Amount: cash.Sub(total)}}
			for _, id := range ids {
				postings = append(postings, ledger.CashPosting{Strategy: ledger.StrategyID(id), Amount: capital[ledger.StrategyID(id)]})
			}
			_, err = s.AccountStore.ApplyCashEvent(ctx, ledger.CashEvent{ID: "live-capital-bootstrap-v1", Kind: ledger.Reconciliation, AccountDelta: cash, Postings: postings, AtMS: now})
			return err
		})
	})
}
