package storage

import (
	"testing"
)

// testQueriesOn binds db to storage with the K-line runtime options of a plain unit test.
func TestQueriesOn(t testing.TB, storage *Storage, db DBTX) *Queries {
	t.Helper()
	return storage.NewQueries(db).WithKlineRuntimeOptions(TestKlineOptions(storage))
}
