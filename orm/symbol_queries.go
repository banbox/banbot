package orm

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
)

// SymbolQueries binds symbol metadata operations to one SymbolState without
// extending the sqlc-generated Queries type. Ordinary Queries remain exactly
// the generated, allocation-free database handle; this adapter is used only
// at the low-frequency symbol/catalog boundary.
type CatalogQueries struct {
	*Queries
	symbols *Catalog
}

// NewSymbolQueries binds an existing generated query handle to explicit
// symbol state. The database handle is not wrapped, so regular query calls
// retain their existing dispatch and cost.
func NewCatalogQueries(q *Queries, symbols *Catalog) *CatalogQueries {
	return &CatalogQueries{Queries: q, symbols: symbols}
}

// WithSymbolState returns a new adapter sharing the same generated query
// handle and using the supplied symbol state.
func (q *Queries) WithCatalog(symbols *Catalog) *CatalogQueries {
	return NewCatalogQueries(q, symbols)
}

func (q *CatalogQueries) symbolState() *Catalog {
	if q == nil {
		return nil
	}
	if q.symbols == nil && q.Queries != nil {
		return q.Queries.symbols
	}
	return q.symbols
}

// resolveQuerySymbolState resolves the catalog for an operation that accepts
// both a query handle and an optional state. A state explicitly supplied by a
// caller wins; otherwise a state already bound to the query is used. The
// operation fails closed when neither owner is present, otherwise a SID could
// be resolved against a different database's catalog.
func resolveQuerySymbolState(q *Queries, state *Catalog) (*Catalog, error) {
	if state != nil {
		return state, nil
	}
	if q != nil {
		if q.symbols != nil {
			return q.symbols, nil
		}
	}
	return nil, fmt.Errorf("symbol operation requires an explicit symbol state")
}

// EnsureListDates keeps listing-date discovery on the state bound to this
// adapter. The package-level EnsureListDates function remains the legacy
// facade for callers that still use a generated *Queries directly.
func (q *CatalogQueries) EnsureListDates(exchange banexg.BanExchange, exsMap map[int32]*Instrument, exsList []*Instrument) *errs.Error {
	if q == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol query is required")
	}
	state := q.symbolState()
	if state == nil {
		return errs.NewMsg(core.ErrBadConfig, "explicit storage requires an explicit symbol state")
	}
	options, err := q.requireKlineRuntimeOptions()
	if err != nil {
		return err
	}
	return EnsureListDatesWithStateAndOptions(q.Queries, state, exchange, exsMap, exsList, options)
}

// WithTx preserves the explicit symbol state across a transaction handle.
func (q *CatalogQueries) WithTx(tx pgx.Tx) *CatalogQueries {
	return NewCatalogQueries(q.Queries.WithTx(tx), q.symbols)
}

// NewTx preserves the explicit symbol state across the transaction helper
// implemented by the generated query handle's owner.
func (q *CatalogQueries) NewTx(ctx context.Context) (*Tx, *CatalogQueries, *errs.Error) {
	if q == nil {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "nil symbol query")
	}
	tx, next, err := q.Queries.NewTx(ctx)
	if err != nil {
		return nil, nil, err
	}
	return tx, NewCatalogQueries(next, q.symbols), nil
}
