package storagetest

import (
	"context"

	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
)

// WithNeverVisiblePoll makes every QuestDB visibility wait evaluate its check exactly once and time out when
// that single look does not hold, instead of polling for the production window. Whether the rows are visible is
// decided by the stub database behind the check (hidden rows keep failing it), so a wait that is not about
// the rows, such as the metadata seed's "WAL fully applied" probe, still passes when the stub reports applied.
func WithNeverVisiblePoll() storage.StorageOption {
	return WithVisibilityPoll(func(_ context.Context, _ qdbx.Window, check func() (bool, error)) (bool, error) {
		return check()
	})
}
