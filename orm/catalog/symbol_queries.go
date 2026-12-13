package catalog

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
)

// SymbolQueries binds symbol metadata operations to one SymbolState without
// extending the Queries type. Ordinary Queries remain exactly
// the allocation-free database handle; this adapter is used only
// at the low-frequency symbol/catalog boundary.
type CatalogQueries struct {
	*storage.Queries
	symbols *Catalog
}

// NewSymbolQueries binds an existing query handle to explicit
// symbol state. The database handle is not wrapped, so regular query calls
// retain their existing dispatch and cost.
func NewCatalogQueries(q *storage.Queries, symbols *Catalog) *CatalogQueries {
	return &CatalogQueries{Queries: q, symbols: symbols}
}

// WithSymbolState returns a new adapter sharing the same query
// handle and using the supplied symbol state.
func (q Store) WithCatalog(symbols *Catalog) *CatalogQueries {
	return NewCatalogQueries(q.Queries, symbols)
}

func (q *CatalogQueries) SymbolState() *Catalog {
	if q == nil {
		return nil
	}
	if q.symbols == nil && q.Queries != nil {
		return On(q.Queries).CatalogState()
	}
	return q.symbols
}

// resolveQuerySymbolState resolves the catalog for an operation that accepts
// both a query handle and an optional state. A state explicitly supplied by a
// caller wins; otherwise a state already bound to the query is used. The
// operation fails closed when neither owner is present, otherwise a SID could
// be resolved against a different database's catalog.
func ResolveQuerySymbolState(q *storage.Queries, state *Catalog) (*Catalog, error) {
	if state != nil {
		return state, nil
	}
	if q != nil {
		if On(q).CatalogState() != nil {
			return On(q).CatalogState(), nil
		}
	}
	return nil, fmt.Errorf("symbol operation requires an explicit symbol state")
}

// WithTx preserves the explicit symbol state across a transaction handle.
func (q *CatalogQueries) WithTx(tx pgx.Tx) *CatalogQueries {
	return NewCatalogQueries(q.Queries.WithTx(tx), q.symbols)
}

// NewTx preserves the explicit symbol state across the transaction helper
// implemented by the query handle's owner.
func (q *CatalogQueries) NewTx(ctx context.Context) (*storage.Tx, *CatalogQueries, *errs.Error) {
	if q == nil {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "nil symbol query")
	}
	tx, next, err := q.Queries.NewTx(ctx)
	if err != nil {
		return nil, nil, err
	}
	return tx, NewCatalogQueries(next, q.symbols), nil
}
