package storage_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestQuestSeriesReadLockUsesCancellationWithoutContextValues(t *testing.T) {
	storage := storagetest.TestStorage(t, true)
	root := storage.ProcessLockRoot()

	releaseExclusive, acquired, err := qdbx.TryLock(root, "series_context_test", qdbx.LockExclusive)
	if err != nil || !acquired {
		t.Fatalf("acquire exclusive process lock: acquired=%v err=%v", acquired, err)
	}
	defer func() {
		if err := releaseExclusive(); err != nil {
			t.Errorf("release exclusive process lock: %v", err)
		}
	}()

	base, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = storage.LockTableRead(ormtest.ContextWithoutValues{Context: base}, "series_context_test")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("read lock error = %v, want context.Canceled", err)
	}
}

func TestQuestSeriesReadLockWaitsForQueuedTableWriter(t *testing.T) {
	storage := storagetest.SeriesRepoLeaselessStorage()

	const table = "series_repo_concurrent_lock"
	unlockRead, err := storage.TableLocks().Read(context.Background(), table, nil)
	if err != nil {
		t.Fatal(err)
	}
	released := false
	t.Cleanup(func() {
		if !released {
			unlockRead()
		}
	})
	writerAcquired := storagetest.QueueTableWriter(t, storage, table)

	type readLockResult struct {
		unlock func()
		err    error
	}
	done := make(chan readLockResult, 1)
	go func() {
		unlock, err := storage.LockTableRead(context.Background(), table)
		done <- readLockResult{unlock: unlock, err: err}
	}()
	select {
	case <-done:
		t.Fatal("series read lock acquired while table writer was queued")
	case <-time.After(50 * time.Millisecond):
	}

	unlockRead()
	released = true
	select {
	case <-writerAcquired:
	case <-time.After(time.Second):
		t.Fatal("queued table writer did not acquire after read lock release")
	}
	result := <-done
	if result.err != nil {
		t.Fatalf("series read lock failed after writer release: %v", result.err)
	}
	result.unlock()
}

func TestBuildSeriesRewriteSQLPreservesSnapshotColumnOrder(t *testing.T) {
	columns := []qdbx.Column{
		{Name: "sid", Type: "INT", UpsertKey: true},
		{Name: "ts", Type: "TIMESTAMP", Designated: true, UpsertKey: true},
		{Name: "end_ms", Type: "LONG"},
		{Name: "metric", Type: "DOUBLE"},
		{Name: "optional_note", Type: "STRING"},
	}

	got, err := qdbx.BuildRewriteSQL("series_rewrite", "series", `"sid" = 7`, "month", "ts", columns)
	if err != nil {
		t.Fatalf("build series rewrite SQL failed: %v", err)
	}
	last := -1
	for _, column := range columns {
		index := strings.Index(got, storage.QuoteIdent(column.Name))
		if index <= last {
			t.Fatalf("rewrite SQL lost snapshot column order at %q: %s", column.Name, got)
		}
		last = index
	}
	if strings.Contains(got, "SELECT *") {
		t.Fatalf("rewrite SQL must project the captured schema explicitly: %s", got)
	}
}
