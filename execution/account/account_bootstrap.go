package account

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/startfail"
)

// BootstrapCapital imports settled cash and explicit strategy allocations in
// one transaction. Restart never repeats allocations or adopts manual exposure.
func (b *SharedAccountBorrow) BootstrapCapital(caller context.Context, capital map[ledger.StrategyID]dnum.Dec, now int64) error {
	return b.BootstrapDeclaredCapital(caller, capital, dnum.Zero, now)
}

// ErrCapitalExceedsBalance: the account capital the configuration declares is larger than the settled cash the venue
// holds, at the moment the account's ledger would be created. The CLI reports it as low_funds with the detail
// capital_exceeds_balance; `tool check-account` reports the same condition as the capital_exceeds_balance issue.
var ErrCapitalExceedsBalance = startfail.Sentinel("capital_exceeds_balance", "execution: declared account capital exceeds actual settled cash")

// BootstrapDeclaredCapital is BootstrapCapital for an account whose robot declares its capital.
//
// declared is the capital the robot declares for the whole account (wallet_amounts of its settlement currency; zero =
// none declared, as for a factor account). The real settled cash must cover it in full: the declaration is the
// budget the risk limits and the strategy sizing are derived from, and a budget the account cannot fund is refused
// before anything is posted. A larger cash is accepted: the surplus stays unassigned and is never traded.
func (b *SharedAccountBorrow) BootstrapDeclaredCapital(caller context.Context, capital map[ledger.StrategyID]dnum.Dec, declared dnum.Dec, now int64) error {
	return b.bootstrapDeclared(caller, capital, declared, now, nil)
}

// BootstrapRegistered is BootstrapDeclaredCapital that also writes the registration record (the declaration the
// ledger is registered with) in the transaction of the capital import: a ledger with capital always has its
// record.
func (b *SharedAccountBorrow) BootstrapRegistered(caller context.Context, capital map[ledger.StrategyID]dnum.Dec, declared dnum.Dec, now int64, record RegistrationRecord) error {
	return b.bootstrapDeclared(caller, capital, declared, now, &record)
}

func (b *SharedAccountBorrow) bootstrapDeclared(caller context.Context, capital map[ledger.StrategyID]dnum.Dec, declared dnum.Dec, now int64, record *RegistrationRecord) error {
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
				return startfail.Refuse(fmt.Errorf("%w: the strategies declare %s, settled cash %s", ErrCapitalExceedsBalance, total, cash), "capital_exceeds_balance",
					map[string]any{"declared": total.String(), "settled_cash": cash.String()})
			}
			if declared.IsPositive() && declared.GreaterThan(cash) {
				return startfail.Refuse(fmt.Errorf("%w: declared %s, settled cash %s: fund the account or lower wallet_amounts", ErrCapitalExceedsBalance, declared, cash),
					"capital_exceeds_balance", map[string]any{"declared": declared.String(), "settled_cash": cash.String()})
			}
			sort.Strings(ids)
			postings := []ledger.CashPosting{{Amount: cash.Sub(total)}}
			for _, id := range ids {
				postings = append(postings, ledger.CashPosting{Strategy: ledger.StrategyID(id), Amount: capital[ledger.StrategyID(id)]})
			}
			event := ledger.CashEvent{ID: "live-capital-bootstrap-v1", Kind: ledger.Reconciliation, AccountDelta: cash, Postings: postings, AtMS: now}
			if record == nil {
				_, err = s.AccountStore.ApplyCashEvent(ctx, event)
				return err
			}
			return s.AccountStore.Atomically(ctx, func(ctx context.Context) error {
				if _, err := s.AccountStore.ApplyCashEvent(ctx, event); err != nil {
					return err
				}
				return s.saveRegistrationRecord(ctx, *record)
			})
		})
	})
}
