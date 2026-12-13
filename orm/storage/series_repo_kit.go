package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
)

// seriesRepoLeaselessStorage is a QuestDB storage without a lease directory: the table locks are then purely the
// in-process read/write locks, which the queued-writer tests below exercise.
func SeriesRepoLeaselessStorage() *Storage {
	return NewStorage(nil, true, "")
}

// queueTableWriter takes the exclusive table lock in the background; acquired closes when it holds the lock.
func QueueTableWriter(t *testing.T, storage *Storage, table string) (acquired <-chan struct{}) {
	t.Helper()
	started := make(chan struct{})
	got := make(chan struct{})
	go func() {
		close(started)
		release, err := storage.TableLocks().Exclusive(context.Background(), table)
		if err != nil {
			t.Error(err)
			return
		}
		close(got)
		_ = release()
	}()
	<-started
	time.Sleep(10 * time.Millisecond)
	return got
}

// openSeriesRepoStorage opens the database the integration switch names for backend ("timescale" or "quest")
// as a storage; the test is skipped without one.
func OpenSeriesRepoStorage(t *testing.T, backend string) *Storage {
	t.Helper()
	var storage *Storage
	if backend == "timescale" {
		storage, _ = RealDBOpen(t, orm.RealDBPgEnv, "timescale")
	} else {
		storage, _ = RealDBOpen(t, orm.RealDBQuestEnv, "questdb")
	}
	return storage
}

func CleanupSeriesRepoTestTable(t *testing.T, storage *Storage, info *orm.SeriesInfo) {
	t.Helper()
	ctx := context.Background()
	q, conn, err := storage.Conn(ctx)
	if err != nil {
		t.Fatalf("Conn failed during cleanup: %v", err)
	}
	defer conn.Release()
	if _, err_ := q.DB.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", QuoteIdent(info.Binding.Table))); err_ != nil {
		t.Fatalf("drop table failed: %v", err_)
	}
	if !storage.IsQuestDB() {
		if _, err_ := q.DB.Exec(ctx, `DELETE FROM sranges WHERE tbl = $1 AND timeframe = $2`, info.Binding.Table, info.TimeFrame); err_ != nil {
			t.Fatalf("cleanup sranges failed: %v", err_)
		}
	}
}

func AssertQuestSeriesPhysicalRows(t *testing.T, storage *Storage, info *orm.SeriesInfo, sid int32, want int64) {
	t.Helper()
	ctx := context.Background()
	q, conn, err := storage.Conn(ctx)
	if err != nil {
		t.Fatalf("Conn failed during physical row assertion: %v", err)
	}
	defer conn.Release()
	binding := orm.NormalizedSeriesBinding(info.Binding)
	var got int64
	sqlText := fmt.Sprintf("SELECT count(*) FROM %s WHERE %s = $1", QuoteIdent(binding.Table), QuoteIdent(binding.SIDColumn))
	if err := q.DB.QueryRow(ctx, sqlText, sid).Scan(&got); err != nil {
		t.Fatalf("count physical rows failed: %v", err)
	}
	if got != want {
		t.Fatalf("expected %d physical rows, got %d", want, got)
	}
}
