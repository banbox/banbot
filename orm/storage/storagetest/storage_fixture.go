package storagetest

import (
	"context"
	"os"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
)

// testStorage is the Storage of a unit test without a database pool: a backend flag, an identity of its own (so
// lease roots, locks and caches never leak between tests) and optional tunables. Its lease root is removed with
// the test. Use storage.NewQueries(db) to bind a database double.
func TestStorage(t testing.TB, questDB bool, opts ...storage.StorageOption) *storage.Storage {
	t.Helper()
	st := storage.NewStorage(nil, questDB, ormtest.StorageIdentity(t), opts...)
	t.Cleanup(func() { _ = os.RemoveAll(st.ProcessLockRoot()) })
	return st
}

// testQueries binds db to a fresh test Storage. The query handle carries runtime options (see testKlineOptions)
// but no exchange and no catalog; bind those with WithExchange / WithSeriesCatalog where a test needs them.
func TestQueries(t testing.TB, db storage.DBTX, questDB bool, opts ...storage.StorageOption) *storage.Queries {
	t.Helper()
	st := TestStorage(t, questDB, opts...)
	return st.NewQueries(db).WithKlineRuntimeOptions(TestKlineOptions(st))
}

// queriesOn binds db to storage like testQueries does, sharing the storage (and with it the caches) with other
// handles of one test.
func QueriesOn(st *storage.Storage, db storage.DBTX) *storage.Queries {
	return st.NewQueries(db).WithKlineRuntimeOptions(TestKlineOptions(st))
}

// testKlineOptions are the K-line runtime options of a plain unit test: not a back-test, not live, a fixed clock.
func TestKlineOptions(st *storage.Storage) storage.KlineRuntimeOptions {
	return storage.NewKlineRuntimeOptions(&core.State{}, &config.Config{}, 1_700_000_000_000, st)
}

// withInstantVisibility makes every QuestDB visibility wait check once and never sleep: a check that is not
// satisfied immediately times out at once. Tests of timeout paths use it to run without real waiting.
func WithInstantVisibility() storage.StorageOption {
	return storage.WithStorageOptions(func(o *storage.StorageOptions) {
		o.Visibility.Poll = func(_ context.Context, _ qdbx.Window, check func() (bool, error)) (bool, error) {
			return check()
		}
	})
}

// withVisibilityPoll replaces the polling loop of the storage (scripted waits).
func WithVisibilityPoll(poll qdbx.PollFunc) storage.StorageOption {
	return storage.WithStorageOptions(func(o *storage.StorageOptions) { o.Visibility.Poll = poll })
}
