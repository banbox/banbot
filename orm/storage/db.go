package storage

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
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
	return &Queries{DB: storage.guard(db), Store: storage}
}

type Queries struct {
	DB        DBTX
	Store     *Storage
	SymbolSrc orm.SymbolSource
	Options   *KlineRuntimeOptions
	Exchange  banexg.Venue
}

// Storage is the owner of this handle.
func (q *Queries) Storage() *Storage { return q.Store }

func (q *Queries) ProcessLockRoot() string { return q.Store.ProcessLockRoot() }

func (q *Queries) SymbolByID(id int32) *orm.Instrument {
	if q == nil || q.SymbolSrc == nil {
		return nil
	}
	return q.SymbolSrc.BySID(id)
}

type DbBeginner interface {
	Begin(context.Context) (pgx.Tx, error)
}

func (q *Queries) Begin(ctx context.Context) (pgx.Tx, *Queries, error) {
	beginner, ok := q.DB.(DbBeginner)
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
		DB:        q.Store.guard(tx),
		Store:     q.Store,
		SymbolSrc: q.SymbolSrc,
		Options:   q.Options,
		Exchange:  q.Exchange,
	}
}

// WithKlineRuntimeOptions binds the low-frequency replay and clock policy to
// this query handle. The value is copied so callers can reuse their options
// without sharing mutable query state.
func (q *Queries) WithKlineRuntimeOptions(options KlineRuntimeOptions) *Queries {
	copy := *q
	copy.Options = &options
	return &copy
}

// WithExchange binds the runtime-owned exchange session used by explicit
// aggregate and market-metadata helpers.
func (q *Queries) WithExchange(exchange banexg.Venue) *Queries {
	copy := *q
	copy.Exchange = exchange
	return &copy
}

// requireKlineRuntimeOptions rejects a query that was not bound to K-line runtime options instead of silently
// borrowing a process-wide replay policy.
func (q *Queries) RequireKlineRuntimeOptions() (KlineRuntimeOptions, *errs.Error) {
	if q.Options != nil {
		options := *q.Options
		if err := ValidateKlineRuntimeOptions(options); err != nil {
			return KlineRuntimeOptions{}, err
		}
		return options, nil
	}
	return KlineRuntimeOptions{}, errs.NewMsg(core.ErrBadConfig,
		"explicit query requires K-line runtime options")
}

// requireExplicitKlineRuntime validates the complete dependency set needed by series reads: the runtime options
// and the exchange session of the alignment helpers.
func (q *Queries) RequireExplicitKlineRuntime() (KlineRuntimeOptions, *errs.Error) {
	options, err := q.RequireKlineRuntimeOptions()
	if err != nil {
		return KlineRuntimeOptions{}, err
	}
	if q.Exchange == nil {
		return KlineRuntimeOptions{}, errs.NewMsg(core.ErrExgNotInit,
			"explicit query requires an exchange adapter")
	}
	return options, nil
}

// klineRuntimeOptions are the bound options; a query without options reads as all-default (no replay, no clock).
func (q *Queries) KlineRuntimeOptions() KlineRuntimeOptions {
	if q.Options != nil {
		return *q.Options
	}
	return KlineRuntimeOptions{}
}
