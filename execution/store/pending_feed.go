package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
)

const PendingFeedsName = "feeds-v1"

type PendingFeedProgress struct {
	EndMS int64
	Bars  int64
}

func ValidatePendingFeeds(feeds map[ledger.PendingFeedID]PendingFeedProgress) error {
	for feed, progress := range feeds {
		if !ledger.ValidPendingFeed(feed) || progress.Bars < 0 || progress.EndMS < 0 || (progress.Bars == 0) != (progress.EndMS == 0) {
			return errors.New("execution: invalid pending feed progress")
		}
	}
	return nil
}

func (s *Store) LoadPendingFeeds(ctx context.Context) (map[ledger.PendingFeedID]PendingFeedProgress, error) {
	body, err := s.StrategyCheckpoint(ctx, PendingBookStrategy, PendingFeedsName)
	if errors.Is(err, sql.ErrNoRows) {
		return map[ledger.PendingFeedID]PendingFeedProgress{}, nil
	}
	if err != nil {
		return nil, err
	}
	feeds := map[ledger.PendingFeedID]PendingFeedProgress{}
	if err := json.Unmarshal(body, &feeds); err != nil {
		return nil, err
	}
	if err := ValidatePendingFeeds(feeds); err != nil {
		return nil, err
	}
	if feeds == nil {
		feeds = map[ledger.PendingFeedID]PendingFeedProgress{}
	}
	return feeds, nil
}

func (s *Store) SavePendingFeeds(ctx context.Context, feeds map[ledger.PendingFeedID]PendingFeedProgress) error {
	if err := ValidatePendingFeeds(feeds); err != nil {
		return err
	}
	body, err := json.Marshal(feeds)
	if err != nil {
		return err
	}
	return s.SaveStrategyCheckpoint(ctx, PendingBookStrategy, PendingFeedsName, body)
}
