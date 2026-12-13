package storagetest

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
)

// integrationQueries is a handle on the storage of the gated integration tests, for cache bookkeeping.
func IntegrationQueries() *storage.Queries { return IntegrationStorage.NewQueries(nil) }

func WaitSRangesEmpty(t *testing.T, sid int32, tbl, tf string) {
	t.Helper()
	ok, err := IntegrationStorage.Visibility().Wait(context.Background(), qdbx.Window{Timeout: 5 * time.Second, Interval: IntegrationStorage.Visibility().Read().Interval}, func() (bool, error) {
		rows, err := IntegrationStorage.Pool().Query(context.Background(), `SELECT start_ms
FROM (
  SELECT start_ms, is_deleted
  FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms
  WHERE sid = $1 AND tbl = $2 AND timeframe = $3
)
WHERE coalesce(is_deleted, false) = false`, sid, tbl, tf)
		if err != nil {
			return false, err
		}
		defer rows.Close()
		for rows.Next() {
			var startMs int64
			if err := rows.Scan(&startMs); err != nil {
				return false, err
			}
			return false, nil
		}
		return rows.Err() == nil, rows.Err()
	})
	if err != nil {
		t.Fatalf("wait for sranges cleanup: %v", err)
	}
	if !ok {
		t.Fatalf("sranges cleanup did not become visible: sid=%d table=%s timeframe=%s", sid, tbl, tf)
	}
}

func WaitSRangesEmptyStable(t *testing.T, sid int32, tbl, tf string, checks int) {
	t.Helper()
	if checks <= 1 {
		WaitSRangesEmpty(t, sid, tbl, tf)
		return
	}
	consecutive := 0
	ok, err := IntegrationStorage.Visibility().Wait(context.Background(), qdbx.Window{Timeout: 5 * time.Second, Interval: IntegrationStorage.Visibility().Read().Interval}, func() (bool, error) {
		rows, err := IntegrationStorage.Pool().Query(context.Background(), `SELECT start_ms
FROM (
  SELECT start_ms, is_deleted
  FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms
  WHERE sid = $1 AND tbl = $2 AND timeframe = $3
)
WHERE coalesce(is_deleted, false) = false`, sid, tbl, tf)
		if err != nil {
			return false, err
		}
		hasRows := rows.Next()
		if hasRows {
			var startMs int64
			if err := rows.Scan(&startMs); err != nil {
				rows.Close()
				return false, err
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return false, err
		}
		if hasRows {
			consecutive = 0
			return false, nil
		}
		consecutive++
		return consecutive >= checks, nil
	})
	if err != nil {
		t.Fatalf("wait for stable sranges cleanup: %v", err)
	}
	if !ok {
		t.Fatalf("sranges cleanup did not stay empty: sid=%d table=%s timeframe=%s", sid, tbl, tf)
	}
}
