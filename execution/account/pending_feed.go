package account

import (
	"context"
	"database/sql"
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


// LegacyPendingFeedBinding carries a deadline expressed in the legacy feed
// counter, not an already execution-owned PendingOrder deadline.
type LegacyPendingFeedBinding struct {
	Strategy ledger.StrategyID
	Lot      ledger.VirtualLotID
	Expiry   ledger.PendingFeedExpiry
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


// SeedPendingBookWithFeeds upgrades legacy metadata without trading or replacing
// authoritative execution state. Feed counters and amended deadlines commit in
// one transaction, including when an older execution book already exists.
func (s *SharedAccount) SeedPendingBookWithFeeds(ctx context.Context, definitions []ledger.PendingDefinition, legacyFeeds map[ledger.PendingFeedID]store.PendingFeedProgress, bindings []LegacyPendingFeedBinding) error {
	if err := store.ValidatePendingBook(definitions); err != nil {
		return err
	}
	if err := store.ValidatePendingFeeds(legacyFeeds); err != nil {
		return err
	}
	type lotKey struct {
		strategy ledger.StrategyID
		lot      ledger.VirtualLotID
	}
	legacy := make(map[lotKey]ledger.PendingFeedExpiry, len(bindings))
	for _, binding := range bindings {
		key := lotKey{binding.Strategy, binding.Lot}
		if !ledger.CanonicalID(string(binding.Strategy)) || !ledger.CanonicalID(string(binding.Lot)) {
			return errors.New("execution: invalid legacy pending feed owner")
		}
		if err := binding.Expiry.Validate(); err != nil {
			return err
		}
		if _, duplicate := legacy[key]; duplicate {
			return errors.New("execution: duplicate legacy pending feed binding")
		}
		legacy[key] = binding.Expiry
	}
	return s.executorFor(ctx).local(func(ctx context.Context) error {
		return s.AccountStore.Atomically(ctx, func(ctx context.Context) error {
			_, bookErr := s.AccountStore.StrategyCheckpoint(ctx, store.PendingBookStrategy, store.PendingBookName)
			if bookErr != nil && !errors.Is(bookErr, sql.ErrNoRows) {
				return bookErr
			}
			book, err := s.AccountStore.LoadPendingBook(ctx)
			if err != nil {
				return err
			}
			bookMissing := errors.Is(bookErr, sql.ErrNoRows)
			if bookMissing {
				book = append([]ledger.PendingDefinition(nil), definitions...)
			}
			_, feedErr := s.AccountStore.StrategyCheckpoint(ctx, store.PendingBookStrategy, store.PendingFeedsName)
			if feedErr != nil && !errors.Is(feedErr, sql.ErrNoRows) {
				return feedErr
			}
			feeds, err := s.AccountStore.LoadPendingFeeds(ctx)
			if err != nil {
				return err
			}
			if errors.Is(feedErr, sql.ErrNoRows) {
				feeds = legacyFeeds
				if feeds == nil {
					feeds = map[ledger.PendingFeedID]store.PendingFeedProgress{}
				}
				if err := s.AccountStore.SavePendingFeeds(ctx, feeds); err != nil {
					return err
				}
			}
			changed := bookMissing
			for n := range book {
				order := &book[n].Order
				deadline, hasLegacy := legacy[lotKey{order.Strategy, order.Lot}]
				if !hasLegacy || order.EntryFeedExpiry != nil {
					continue
				}
				// If execution has already observed newer feed facts, preserve the
				// legacy remaining lifetime, not its unrelated absolute counter.
				remaining := max(int64(0), deadline.ExpiresAtBar-legacyFeeds[deadline.Feed].Bars)
				if feeds[deadline.Feed].Bars > math.MaxInt64-remaining {
					return errors.New("execution: migrated pending feed deadline overflow")
				}
				order.EntryFeedExpiry = &ledger.PendingFeedExpiry{Feed: deadline.Feed, ExpiresAtBar: feeds[deadline.Feed].Bars + remaining}
				order.Entry.Conditions.StopBars = 0
				changed = true
			}
			if !changed {
				return nil
			}
			checkpoint, err := store.PendingBookCheckpoint(book)
			if err != nil {
				return err
			}
			return s.AccountStore.SaveAcceptedCheckpoint(ctx, checkpoint)
		})
	})
}
