package storagetest

import (
	"testing"

	"github.com/banbox/banbot/orm/storage"
)

// testQueriesOn binds db to storage with the K-line runtime options of a plain unit test.
func TestQueriesOn(t testing.TB, storage *storage.Storage, db storage.DBTX) *storage.Queries {
	t.Helper()
	return storage.NewQueries(db).WithKlineRuntimeOptions(TestKlineOptions(storage))
}
