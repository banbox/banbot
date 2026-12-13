package catalog

import (
	"context"
	"testing"

	ormStorage "github.com/banbox/banbot/orm/storage"
)

func RealDBFinQueries(t *testing.T, storage *ormStorage.Storage, nowMS int64) (*Catalog, *ormStorage.Queries, func()) {
	t.Helper()
	ctx := context.Background()
	base, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	catalog := NewCatalog()
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, nowMS, storage)
	options.Live = true
	q := On(base).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options)
	return catalog, q, conn.Release
}
