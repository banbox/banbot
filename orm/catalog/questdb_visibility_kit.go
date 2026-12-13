package catalog

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
)

// questVisibilitySymbols builds the symbol catalog a visibility query is bound
// to; an explicit catalog also requires explicit K-line options.
func QuestVisibilitySymbols(t *testing.T, exs *orm.Instrument) *Catalog {
	t.Helper()
	state := NewCatalog()
	if exs != nil {
		state.Cache(exs)
	}
	return state
}

func QuestVisibilityQueries(t *testing.T, db storage.DBTX, symbols *Catalog, opts ...storage.StorageOption) *storage.Queries {
	t.Helper()
	return On(storage.TestQueries(t, db, true, opts...)).WithSeriesCatalog(symbols)
}
