package catalogtest

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm/catalog"
	ormStorage "github.com/banbox/banbot/orm/storage"
)

func RealDBFinQueries(t *testing.T, storage *ormStorage.Storage, nowMS int64) (*catalog.Catalog, *ormStorage.Queries, func()) {
	t.Helper()
	ctx := context.Background()
	base, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	cat := catalog.NewCatalog()
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, nowMS, storage)
	options.Live = true
	q := catalog.On(base).WithSeriesCatalog(cat).WithKlineRuntimeOptions(options)
	return cat, q, conn.Release
}
