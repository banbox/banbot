package orm

import (
	"context"
	"strings"

	"github.com/banbox/banexg/errs"
)

// MetaOps are the dialect differences of the metadata stores (adjustment factors, fundamentals, the instrument
// master, rule history). Each method is one narrow difference; the stores call them instead of branching on
// the engine.
type MetaOps interface {
	// ---- keyed versioned tables beyond the VersionedTable basics ----

	// WriteCycle runs one read-plan-write cycle of a scope: plan reads through r and returns the write (nil for
	// nothing to write), which runs through w and returns the rows written. PG runs both inside one transaction
	// holding the transaction-scoped advisory lock of (table, scope); QuestDB holds the table's read lease, waits
	// until its WAL is applied before planning, and may report a visibility timeout after a successful write:
	// then the written count comes with the error.
	WriteCycle(ctx context.Context, q *Queries, spec *TableSpec, scope any, what string,
		plan func(r *Queries) (write func(w *Queries) (int, *errs.Error), err error)) (int, *errs.Error)
	// DeleteWhere hard-deletes the rows of spec that pass the key and fact conditions of f. It reports false
	// when the backend keeps removals as versions (QuestDB, soft-delete tables) and deleted nothing.
	DeleteWhere(ctx context.Context, q *Queries, spec *TableSpec, f CurrentFilter) (handled bool, err error)
	// FingerprintSQL is a query returning (row count, content mark) of spec's table: it changes whenever any
	// process writes or removes a row.
	FingerprintSQL(spec *TableSpec) string

	// ---- time-series tables written with a ts column (fundamentals) ----

	// TimeArg is the bound argument comparing or storing the time ms in a ts column (QuestDB: a timestamp; PG:
	// the number of milliseconds).
	TimeArg(ms int64) any
	// TimeScan returns the destination that scans a ts column and the function reading it as unix ms.
	TimeScan() (dest any, ms func() int64)
	// JSONFloat is the expression extracting the number field name of the JSON column col.
	JSONFloat(col, name string) string
	// JSONSelect is the select expression of the JSON column col as text.
	JSONSelect(col string) string
	// JSONParam is the n-th placeholder bound to a JSON text value of a JSON column.
	JSONParam(n int) string
	// InsertIgnoreTail ends an INSERT so that a row of an existing key (key columns keys) is left alone (QuestDB
	// replaces it by dedup).
	InsertIgnoreTail(keys string) string
	// InWriteTx runs a multi-statement write: PG in one transaction, QuestDB directly (its writes are not
	// transactional).
	InWriteTx(ctx context.Context, q *Queries, fn func(w *Queries) error) error
	// AwaitApplied waits until every earlier write of table is applied so a following read plans from all of
	// them; it does nothing on PG. A timeout is an error.
	AwaitApplied(ctx context.Context, q *Queries, table, what string) error
	// AwaitRow waits until a row of table matching where (bound with args) can be read back; it does nothing on
	// PG. timeoutErr builds the error of a timeout.
	AwaitRow(ctx context.Context, q *Queries, table, where string, args []any, timeoutErr func() error) error
	// FinAsOfSQL is the query answering one as-of time of a fundamentals table: the visible version of every
	// period at time args[0] (and not before args[1] when lower is set) for sids, which are bound as an array
	// parameter unless inlined. It returns the query and its arguments.
	FinAsOfSQL(cols, table, periodIn string, args []any, lower bool, sids []int32, inline bool) (string, []any)
	// TimeWindowStats reads the row count and the latest ts (unix ms) of table under where.
	TimeWindowStats(ctx context.Context, q *Queries, table, where string, args []any) (rows, lastMS int64, err error)
}

// CatalogOps are the dialect differences of the instrument master (instrument / instrument_ver on PG,
// instrument_q on QuestDB) and its aliases.
type CatalogOps interface {
	// InstrumentSelect is the select list of an instrument read (ts as unix microseconds).
	InstrumentSelect() string
	// ListScopesSQL lists the scopes that have a live instrument.
	ListScopesSQL() string
	// ListInstrumentsSQL reads the current version of every live instrument of scope ("" = all), by sid.
	ListInstrumentsSQL(scope string) (string, []any)
	// InstrumentVersionTable is the table of every stored instrument version.
	InstrumentVersionTable() string
	// CurrentInstrument reads the current version of sid for a change of it; QuestDB waits until the row is
	// visible (it may have just been added). PG returns nil without error when there is none.
	CurrentInstrument(ctx context.Context, q *Queries, sid int32) (*Instrument, error)
	// WriteInstrumentVersion writes next as the new version after cur and calls publish once it is written.
	// QuestDB then waits until the version is visible: a timeout is an error and the written version stays.
	// written reports whether a version was written.
	WriteInstrumentVersion(ctx context.Context, q *Queries, state *Catalog, cur, next *Instrument, publish func() error) (written bool, err error)
	// WriteInstrumentVersions writes new versions of the catalog's instruments above floor (a version in unix
	// microseconds) and publishes each. QuestDB reserves one run of strictly increasing versions and returns
	// after every one is visible. It returns how many were written or published.
	WriteInstrumentVersions(ctx context.Context, q *Queries, state *Catalog, todo []*Instrument, floor int64, publish func(*Instrument) error) (int, error)
	// DeleteInstrument removes sid from the live master and the catalog (QuestDB: a tombstone version; PG: the
	// current row, the history stays closed by a tombstone). The sid is never reused.
	DeleteInstrument(ctx context.Context, q *Queries, state *Catalog, sid int32) error
	// WriteAliases upserts or, with del, removes aliases and applies each to the catalog. QuestDB returns after
	// the last version is visible.
	WriteAliases(ctx context.Context, q *Queries, state *Catalog, aliases []*SymbolAlias, del bool) error
	// AddInstruments registers new instruments of the catalog with their SIDs in the master, under the
	// allocator's ensure lock.
	AddInstruments(ctx context.Context, q *Queries, state *Catalog, arg []*Instrument) (int64, error)
	// ReservationLease holds off other local writers of SID reservations until released.
	ReservationLease(ctx context.Context, q *Queries, allocator *SIDAllocator) (func() error, error)
	// WriteRuleVersion stores a historical instrument version (rule history) at ins.Ver; the current row is
	// untouched and a version of the same time is replaced.
	WriteRuleVersion(ctx context.Context, q *Queries, ins *Instrument) error
	// AwaitRuleVersions waits until the written historical versions can be read back (QuestDB; PG returns at
	// once).
	AwaitRuleVersions(ctx context.Context, q *Queries, written []*Instrument) error
}

// CatalogBackend is the Backend with the instrument-master operations.
type CatalogBackend interface {
	Backend
	CatalogOps
}

// textConcat joins the columns of spec as text with ':' between them, for a PG content hash.
func textConcat(cols []string) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = c + "::text"
	}
	return strings.Join(parts, " || ':' || ")
}

// sameEngine reports whether two storages run the same database engine.
func (s *Storage) sameEngine(o *Storage) bool { return s.Kind() == o.Kind() }

// catalogBackend is the instrument-master side of the storage's backend.
func catalogBackendOf(s *Storage) CatalogBackend {
	switch b := s.Backend().(type) {
	case *pgBackend:
		return pgCatalog{b}
	case *questBackend:
		return questCatalog{b}
	}
	return nil
}

func (q *Queries) catalogBackend() CatalogBackend { return catalogBackendOf(q.storage) }
