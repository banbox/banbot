package storage

import (
	"context"

	"github.com/banbox/banbot/orm/qdbx"
)

// withNeverVisiblePoll makes every QuestDB visibility wait check once and then time out, as if the WAL never
// applied the rows.
func WithNeverVisiblePoll() StorageOption {
	return WithVisibilityPoll(func(_ context.Context, _ qdbx.Window, check func() (bool, error)) (bool, error) {
		if _, err := check(); err != nil {
			return false, err
		}
		return false, nil
	})
}
