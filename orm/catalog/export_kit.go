package catalog

import (
	"testing"
)

// NewMemCatalogForTest is a catalog on an in-memory instrument master (PostgreSQL or QuestDB semantics).
func NewMemCatalogForTest(t *testing.T, quest bool) *Catalog {
	catalog, _ := newMemCatalog(t, quest, "")
	return catalog
}
