package ledger

import (
	"errors"
)

type PendingFeedID string

type PendingFeedExpiry struct {
	Feed         PendingFeedID
	ExpiresAtBar int64
	// A newly accepted order cannot spend its lifetime on closed facts still
	// queued before its acceptance. Zero preserves legacy feed-counter semantics.
	NotBeforeEndMS int64 `json:",omitempty"`
}

func ValidPendingFeed(feed PendingFeedID) bool {
	return CanonicalID(string(feed)) && len(feed) <= 512
}

func (e PendingFeedExpiry) Validate() error {
	if !ValidPendingFeed(e.Feed) || e.ExpiresAtBar < 0 || e.NotBeforeEndMS < 0 {
		return errors.New("execution: invalid pending feed expiry")
	}
	return nil
}
