package catalog

import (
	"fmt"

	ormStorage "github.com/banbox/banbot/orm/storage"
)

// catalogState is the Catalog bound to this handle, nil when none is.
func (q Store) CatalogState() *Catalog {
	if q.Queries == nil {
		return nil
	}
	c, _ := q.SymbolSrc.(*Catalog)
	return c
}

// requireSymbolState makes database handles fail closed when a symbol
// operation was not given the matching runtime catalog.
func (q Store) requireSymbolState() (*Catalog, error) {
	if q.Queries == nil {
		return nil, fmt.Errorf("symbol query is required")
	}
	if c := q.CatalogState(); c != nil {
		return c, nil
	}
	return nil, fmt.Errorf("symbol query requires an explicit symbol state")
}

// WithSeriesSymbolState returns a query handle that resolves adjustment
// constituent SIDs from the supplied runtime catalog.
func (q Store) WithSeriesCatalog(symbols *Catalog) *ormStorage.Queries {
	copy := *q.Queries
	copy.SymbolSrc = nil
	if symbols != nil {
		copy.SymbolSrc = symbols
	}
	return &copy
}
