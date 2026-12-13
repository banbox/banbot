package account

import (
	"context"
	"errors"
	"math"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

type PendingFeedObservation struct {
	Feed   ledger.PendingFeedID
	EndMS  int64
	Closed bool
	WarmUp bool
}

// ObservePendingFeed persists a feed fact independently of quote availability,
// account readiness and any subsequent cancellation or rebalance failure.
func (b *SharedAccountBorrow) ObservePendingFeed(callerCtx context.Context, observation PendingFeedObservation) (bool, error) {
	accepted := false
	err := b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, callerCtx)
		defer done()
		return s.executorFor(ctx).local(func(ctx context.Context) error {
			if !ledger.ValidPendingFeed(observation.Feed) || observation.EndMS < 0 {
				return errors.New("execution: invalid pending feed observation")
			}
			if !observation.Closed || observation.WarmUp {
				return nil
			}
			if observation.EndMS == 0 {
				return errors.New("execution: closed pending feed requires an end timestamp")
			}
			return s.AccountStore.Atomically(ctx, func(ctx context.Context) error {
				feeds, err := s.AccountStore.LoadPendingFeeds(ctx)
				if err != nil {
					return err
				}
				progress := feeds[observation.Feed]
				if observation.EndMS <= progress.EndMS {
					return nil
				}
				if progress.Bars == math.MaxInt64 {
					return errors.New("execution: pending feed counter overflow")
				}
				definitions, err := s.AccountStore.LoadPendingBook(ctx)
				if err != nil {
					return err
				}
				changed := false
				for n := range definitions {
					order := &definitions[n].Order
					expiry := order.EntryFeedExpiry
					if expiry == nil || expiry.Feed != observation.Feed || expiry.NotBeforeEndMS == 0 || observation.EndMS > expiry.NotBeforeEndMS || order.Canceled || order.Entry.State == ledger.Filled || order.Entry.State == ledger.Canceled || order.Entry.State == ledger.Expired {
						continue
					}
					if expiry.ExpiresAtBar == math.MaxInt64 {
						return errors.New("execution: pending feed deadline overflow")
					}
					// Offset the shared feed increment for this order only. Older
					// orders may legitimately consume the same observation.
					expiry.ExpiresAtBar++
					changed = true
				}
				feeds[observation.Feed] = store.PendingFeedProgress{EndMS: observation.EndMS, Bars: progress.Bars + 1}
				if err := s.AccountStore.SavePendingFeeds(ctx, feeds); err != nil {
					return err
				}
				if changed {
					checkpoint, err := store.PendingBookCheckpoint(definitions)
					if err != nil {
						return err
					}
					if err := s.AccountStore.SaveStrategyCheckpoint(ctx, checkpoint.Strategy, checkpoint.Name, checkpoint.Payload); err != nil {
						return err
					}
				}
				accepted = true
				return nil
			})
		})
	})
	return accepted && err == nil, err
}

// BindPendingFeedExpiry runs under WithState, alongside acceptance of the entry.
// Feed clocks and quote bar clocks must never be mixed for the same request.
func (s *SharedAccount) BindPendingFeedExpiry(ctx context.Context, order *ledger.PendingOrder, feed ledger.PendingFeedID, bars int64) error {
	return s.BindPendingFeedExpiryAt(ctx, order, feed, bars, 0)
}

// BindPendingFeedExpiryAt binds new commands to the owner's acceptance clock,
// not to delayed consumption of a public fact generated before acceptance.
func (s *SharedAccount) BindPendingFeedExpiryAt(ctx context.Context, order *ledger.PendingOrder, feed ledger.PendingFeedID, bars, acceptedMS int64) error {
	if order == nil || !ledger.ValidPendingFeed(feed) || bars <= 0 || acceptedMS < 0 {
		return errors.New("execution: invalid pending feed binding")
	}
	feeds, err := s.AccountStore.LoadPendingFeeds(ctx)
	if err != nil {
		return err
	}
	if feeds[feed].Bars > math.MaxInt64-bars {
		return errors.New("execution: pending feed deadline overflow")
	}
	order.EntryFeedExpiry = &ledger.PendingFeedExpiry{Feed: feed, ExpiresAtBar: feeds[feed].Bars + bars, NotBeforeEndMS: acceptedMS}
	order.Entry.Conditions.StopBars = 0
	return nil
}

func (s *SharedAccount) ExpirePendingFeeds(ctx context.Context, definitions []ledger.PendingDefinition) error {
	feeds, err := s.AccountStore.LoadPendingFeeds(ctx)
	if err != nil {
		return err
	}
	for n := range definitions {
		order := &definitions[n].Order
		if order.EntryFeedExpiry == nil || order.Canceled || order.Entry.State == ledger.Filled || order.Entry.State == ledger.Canceled {
			continue
		}
		if err := order.EntryFeedExpiry.Validate(); err != nil {
			return err
		}
		if feeds[order.EntryFeedExpiry.Feed].Bars >= order.EntryFeedExpiry.ExpiresAtBar {
			order.Entry.State, order.Entry.ReservedSteps = ledger.Expired, 0
		}
	}
	return nil
}
