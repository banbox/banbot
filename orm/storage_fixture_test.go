package orm

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/qdbx"
)

// testStorage is the Storage of a unit test without a database pool: a backend flag, an identity of its own (so
// lease roots, locks and caches never leak between tests) and optional tunables. Its lease root is removed with
// the test. Use storage.NewQueries(db) to bind a database double.
func testStorage(t testing.TB, questDB bool, opts ...StorageOption) *Storage {
	t.Helper()
	identity := fmt.Sprintf("test:%s:%d", t.Name(), time.Now().UnixNano())
	storage := NewStorage(nil, questDB, identity, opts...)
	t.Cleanup(func() { _ = os.RemoveAll(storage.ProcessLockRoot()) })
	return storage
}

// testQueries binds db to a fresh test Storage. The query handle carries runtime options (see testKlineOptions)
// but no exchange and no catalog; bind those with WithExchange / WithSeriesCatalog where a test needs them.
func testQueries(t testing.TB, db DBTX, questDB bool, opts ...StorageOption) *Queries {
	t.Helper()
	storage := testStorage(t, questDB, opts...)
	return storage.NewQueries(db).WithKlineRuntimeOptions(testKlineOptions(storage))
}

// queriesOn binds db to storage like testQueries does, sharing the storage (and with it the caches) with other
// handles of one test.
func queriesOn(storage *Storage, db DBTX) *Queries {
	return storage.NewQueries(db).WithKlineRuntimeOptions(testKlineOptions(storage))
}

// testKlineOptions are the K-line runtime options of a plain unit test: not a back-test, not live, a fixed clock.
func testKlineOptions(storage *Storage) KlineRuntimeOptions {
	return NewKlineRuntimeOptions(&core.State{}, &config.Config{}, 1_700_000_000_000, storage)
}

// withInstantVisibility makes every QuestDB visibility wait check once and never sleep: a check that is not
// satisfied immediately times out at once. Tests of timeout paths use it to run without real waiting.
func withInstantVisibility() StorageOption {
	return WithStorageOptions(func(o *StorageOptions) {
		o.Visibility.Poll = func(_ context.Context, _ qdbx.Window, check func() (bool, error)) (bool, error) {
			return check()
		}
	})
}

// withVisibilityPoll replaces the polling loop of the storage (scripted waits).
func withVisibilityPoll(poll qdbx.PollFunc) StorageOption {
	return WithStorageOptions(func(o *StorageOptions) { o.Visibility.Poll = poll })
}

// withMemIntents stores table swap intents in memory instead of files below the lease root.
func withMemIntents(store qdbx.IntentStore) StorageOption {
	return WithStorageOptions(func(o *StorageOptions) { o.Hooks.Intents = store })
}
