package account

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// ExternalOrderHint contains identity only. Streamed quantities and fees are
// deliberately excluded; only a complete terminal query can supply economics.
type ExternalOrderHint struct {
	Symbol     string
	ExchangeID string
	ClientID   string
}

// RecoverExternalReport queries and commits a complete batch under the account
// owner gate. Admission remains stopped until the following full reconciliation.
func (b *SharedAccountBorrow) RecoverExternalReport(callerCtx context.Context, report BanexgStreamReport) error {
	err := b.Use(func(s *SharedAccount) error {
		if s.Opts.TakeoverStrategy == "" {
			return s.describeExternal(callerCtx, b, report)
		}
		recovery, ok := s.Opts.Adapter.(interface {
			RecoverExternal(context.Context, BanexgStreamReport) ([]store.ExternalPositionEvent, error)
		})
		if !ok {
			return errors.New("execution: complete external order recovery is unsupported")
		}
		s.Ready = false
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			ctx, done := JoinedOperationContext(ownerCtx, b.Ctx)
			defer done()
			ctx, callerDone := JoinedOperationContext(ctx, callerCtx)
			defer callerDone()
			ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			events, err := recovery.RecoverExternal(ctx, report)
			if err != nil || len(events) == 0 {
				return errors.Join(errors.New("execution: external report has no complete terminal trade history"), err)
			}
			return s.AccountStore.Atomically(ctx, func(ctx context.Context) error {
				if err := s.AccountStore.ValidateExternalRecoveryBaseline(ctx, events); err != nil {
					return err
				}
				var now int64
				for _, event := range events {
					if _, err := s.AccountStore.ApplyExternalPosition(ctx, event); err != nil {
						return err
					}
					now = max(now, event.AtMS)
				}
				_, err := s.AccountStore.AutoTakeoverExternal(ctx, s.Opts.TakeoverStrategy, now)
				return err
			})
		})
	})
	if err == nil {
		b.service.NotifyCommitted()
	}
	return err
}

// describeExternal is the cause recorded when an account without a takeover owner sees an order the robot did not
// send: what it did, so that the operator knows why trading stopped. Nothing is booked.
func (s *SharedAccount) describeExternal(callerCtx context.Context, b *SharedAccountBorrow, report BanexgStreamReport) error {
	booked := false
	symbol := ""
	if report.ExternalOrder != nil {
		symbol = report.ExternalOrder.Symbol
	}
	what := fmt.Sprintf("execution: order %s %s was not placed by this robot and changed the account", report.UnassignedExchangeID, symbol)
	// the venue's own record says what it did; without it the order identity above is still reported
	if recovery, ok := s.Opts.Adapter.(interface {
		RecoverExternal(context.Context, BanexgStreamReport) ([]store.ExternalPositionEvent, error)
	}); ok {
		_ = s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			ctx, done := JoinedOperationContext(ownerCtx, b.Ctx)
			defer done()
			ctx, callerDone := JoinedOperationContext(ctx, callerCtx)
			defer callerDone()
			ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			events, err := recovery.RecoverExternal(ctx, report)
			if err != nil || len(events) == 0 {
				return nil
			}
			// an alignment may already have booked this order: a late report of it changes nothing
			if booked, err = s.AccountStore.EventsRecorded(ctx, events); err != nil || booked {
				return nil
			}
			instrument, steps, notional := events[0].Instrument, int64(0), dnum.Zero
			for _, e := range events {
				steps += e.Steps
				notional = notional.Add(instrument.Notional(e.Steps, e.Price))
			}
			snapshot, err := s.AccountStore.Snapshot(ctx)
			if err != nil {
				return nil
			}
			var held int64
			for _, lot := range snapshot.Lots {
				if lot.Instrument.ID == instrument.ID {
					held += lot.SignedSteps
				}
			}
			effect := "changed the account"
			if held != 0 && held > 0 != (events[0].Side == ledger.Buy) {
				effect = "reduced the robot's position"
			}
			what = fmt.Sprintf("execution: order %s was not placed by this robot and %s: %s %s %s at %s", report.UnassignedExchangeID,
				effect, events[0].Side, stepQuantity(instrument, steps), symbol, instrument.AveragePrice(steps, notional))
			return nil
		})
	}
	if booked {
		return nil
	}
	return errors.New(what + "; align the ledger with the exchange on the risk page, or set take_over_strat so that a strategy owns manual orders")
}
