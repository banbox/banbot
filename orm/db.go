package orm

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type DBTX interface {
	Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error)
	Query(context.Context, string, ...interface{}) (pgx.Rows, error)
	QueryRow(context.Context, string, ...interface{}) pgx.Row
	CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error)
}

// NewWithStorage binds a low-level database handle to the Storage that owns it. The generated query methods
// remain allocation-free; the owner supplies the backend, the coordination identity and the tunables. Every
// Queries has a Storage: there is no storage-less handle.
func NewWithStorage(db DBTX, storage *Storage) *Queries {
	return &Queries{db: db, storage: storage}
}

type Queries struct {
	db       DBTX
	storage  *Storage
	symbols  SymbolSource
	options  *KlineRuntimeOptions
	exchange banexg.BanExchange
}

// SymbolSource is the runtime instrument master a query handle resolves sids from; *Catalog implements it.
type SymbolSource interface {
	BySID(sid int32) *Instrument
}

// catalogState is the Catalog bound to this handle, nil when none is.
func (q *Queries) catalogState() *Catalog {
	if q == nil {
		return nil
	}
	c, _ := q.symbols.(*Catalog)
	return c
}

// Storage is the owner of this handle.
func (q *Queries) Storage() *Storage { return q.storage }

// isQuestDB is kept for the instrument, finance and adjustment stores, which migrate to the Backend separately.

func (q *Queries) processLockRoot() string { return q.storage.ProcessLockRoot() }

func (q *Queries) symbolByID(id int32) *Instrument {
	if q == nil || q.symbols == nil {
		return nil
	}
	return q.symbols.BySID(id)
}

// requireSymbolState makes database handles fail closed when a symbol
// operation was not given the matching runtime catalog.
func (q *Queries) requireSymbolState() (*Catalog, error) {
	if q == nil {
		return nil, fmt.Errorf("symbol query is required")
	}
	if c := q.catalogState(); c != nil {
		return c, nil
	}
	return nil, fmt.Errorf("symbol query requires an explicit symbol state")
}

type dbBeginner interface {
	Begin(context.Context) (pgx.Tx, error)
}

func (q *Queries) begin(ctx context.Context) (pgx.Tx, *Queries, error) {
	beginner, ok := q.db.(dbBeginner)
	if !ok {
		return nil, nil, fmt.Errorf("database connection does not support transactions")
	}
	tx, err := beginner.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	return tx, q.WithTx(tx), nil
}

func (q *Queries) WithTx(tx pgx.Tx) *Queries {
	return &Queries{
		db:       tx,
		storage:  q.storage,
		symbols:  q.symbols,
		options:  q.options,
		exchange: q.exchange,
	}
}

// WithSeriesSymbolState returns a query handle that resolves adjustment
// constituent SIDs from the supplied runtime catalog.
func (q *Queries) WithSeriesCatalog(symbols *Catalog) *Queries {
	copy := *q
	copy.symbols = nil
	if symbols != nil {
		copy.symbols = symbols
	}
	return &copy
}

// WithKlineRuntimeOptions binds the low-frequency replay and clock policy to
// this query handle. The value is copied so callers can reuse their options
// without sharing mutable query state.
func (q *Queries) WithKlineRuntimeOptions(options KlineRuntimeOptions) *Queries {
	copy := *q
	copy.options = &options
	return &copy
}

// WithExchange binds the runtime-owned exchange session used by explicit
// aggregate and market-metadata helpers.
func (q *Queries) WithExchange(exchange banexg.BanExchange) *Queries {
	copy := *q
	copy.exchange = exchange
	return &copy
}

// requireKlineRuntimeOptions rejects a query that was not bound to K-line runtime options instead of silently
// borrowing a process-wide replay policy.
func (q *Queries) requireKlineRuntimeOptions() (KlineRuntimeOptions, *errs.Error) {
	if q.options != nil {
		options := *q.options
		if err := validateKlineRuntimeOptions(options); err != nil {
			return KlineRuntimeOptions{}, err
		}
		return options, nil
	}
	return KlineRuntimeOptions{}, errs.NewMsg(core.ErrBadConfig,
		"explicit query requires K-line runtime options")
}

// requireExplicitKlineRuntime validates the complete dependency set needed by series reads: the runtime options
// and the exchange session of the alignment helpers.
func (q *Queries) requireExplicitKlineRuntime() (KlineRuntimeOptions, *errs.Error) {
	options, err := q.requireKlineRuntimeOptions()
	if err != nil {
		return KlineRuntimeOptions{}, err
	}
	if q.exchange == nil {
		return KlineRuntimeOptions{}, errs.NewMsg(core.ErrExgNotInit,
			"explicit query requires an exchange adapter")
	}
	return options, nil
}

// klineRuntimeOptions are the bound options; a query without options reads as all-default (no replay, no clock).
func (q *Queries) klineRuntimeOptions() KlineRuntimeOptions {
	if q.options != nil {
		return *q.options
	}
	return KlineRuntimeOptions{}
}
