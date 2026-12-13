package catalogtest

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

// questVisibilitySymbols builds the symbol catalog a visibility query is bound
// to; an explicit catalog also requires explicit K-line options.
func QuestVisibilitySymbols(t *testing.T, exs *orm.Instrument) *catalog.Catalog {
	t.Helper()
	state := catalog.NewCatalog()
	if exs != nil {
		state.Cache(exs)
	}
	return state
}

func QuestVisibilityQueries(t *testing.T, db storage.DBTX, symbols *catalog.Catalog, opts ...storage.StorageOption) *storage.Queries {
	t.Helper()
	return catalog.On(storagetest.TestQueries(t, db, true, opts...)).WithSeriesCatalog(symbols)
}
