package storage

import (
	"context"
	"time"

	"github.com/banbox/banbot/orm/qdbx"
)

// waitRead, waitSeries, waitGrace and waitVerify poll check inside the matching qdbx.Visibility window of the
// storage behind q.
func (q *Queries) WaitRead(ctx context.Context, check func() (bool, error)) (bool, error) {
	return q.Store.WaitRead(ctx, check)
}

func (q *Queries) WaitSeries(ctx context.Context, check func() (bool, error)) (bool, error) {
	return q.Store.WaitSeries(ctx, check)
}

func (q *Queries) WaitGrace(ctx context.Context, check func() (bool, error)) (bool, error) {
	return q.Store.WaitGrace(ctx, check)
}

// waitForQuestTimestampVisible waits for QuestDB's WAL-applied max timestamp. A successful INSERT can be
// temporarily invisible to a subsequent SELECT, so a window that expires is reported through timeoutErr (a
// retryable database-read error) while query failures and context cancellation are returned unchanged.
func WaitForQuestTimestampVisible(ctx context.Context, q *Queries, query string, args []any, want time.Time, timeoutErr func() error) error {
	vis := q.Store.Visibility()
	err := vis.WaitTimestamp(ctx, q.DB, vis.Read(), query, args, want)
	if qdbx.IsTimeout(err) {
		return timeoutErr()
	}
	return err
}
