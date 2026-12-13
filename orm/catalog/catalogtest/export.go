package catalogtest

import (
	"testing"

	"github.com/banbox/banbot/orm/catalog"
)

// NewMemCatalogForTest is a catalog on an in-memory instrument master (PostgreSQL or QuestDB semantics).
func NewMemCatalogForTest(t *testing.T, quest bool) *catalog.Catalog {
	catalog, _ := NewMemCatalog(t, quest, "")
	return catalog
}
