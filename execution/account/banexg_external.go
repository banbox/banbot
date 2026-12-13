package account

import (
	"context"
	"errors"
	"time"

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
			return errors.New("execution: external takeover owner is not configured")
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
