package catalog

import (
	"context"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
)

// CatalogOps are the dialect differences of the instrument master (instrument / instrument_ver on PG,
// instrument_q on QuestDB) and its aliases.
type CatalogOps interface {
	// InstrumentSelect is the select list of an instrument read (ts as unix microseconds).
	InstrumentSelect() string
	// SeriesCountSQL counts the recorded series coverage rows of the sid $1.
	SeriesCountSQL() string
	// ListScopesSQL lists the scopes that have a live instrument.
	ListScopesSQL() string
	// ListInstrumentsSQL reads the current version of the live instruments that pass f (the zero filter = all),
	// by sid. A sid list is a keyed read: only those rows are looked up and returned.
	ListInstrumentsSQL(f InstrumentFilter) (string, []any)
	// ScopeAssetCountsSQL counts the live instruments per (scope, asset), ordered by both.
	ScopeAssetCountsSQL() string
	// InstrumentVersionTable is the table of every stored instrument version.
	InstrumentVersionTable() string
	// CurrentInstrument reads the current version of sid for a change of it; QuestDB waits until the row is
	// visible (it may have just been added). PG returns nil without error when there is none.
	CurrentInstrument(ctx context.Context, q *storage.Queries, sid int32) (*orm.Instrument, error)
	// WriteInstrumentVersion writes next as the new version after cur and calls publish once it is written.
	// QuestDB then waits until the version is visible: a timeout is an error and the written version stays.
	// written reports whether a version was written.
	WriteInstrumentVersion(ctx context.Context, q *storage.Queries, state *Catalog, cur, next *orm.Instrument, publish func() error) (written bool, err error)
	// WriteInstrumentVersions writes new versions of the catalog's instruments above floor (a version in unix
	// microseconds) and publishes each. QuestDB reserves one run of strictly increasing versions and returns
	// after every one is visible. It returns how many were written or published.
	WriteInstrumentVersions(ctx context.Context, q *storage.Queries, state *Catalog, todo []*orm.Instrument, floor int64, publish func(*orm.Instrument) error) (int, error)
	// DeleteInstrument removes sid from the live master and the catalog (QuestDB: a tombstone version; PG: the
	// current row, the history stays closed by a tombstone). The sid is never reused.
	DeleteInstrument(ctx context.Context, q *storage.Queries, state *Catalog, sid int32) error
	// WriteAliases upserts or, with del, removes aliases and applies each to the catalog. QuestDB returns after
	// the last version is visible.
	WriteAliases(ctx context.Context, q *storage.Queries, state *Catalog, aliases []*orm.SymbolAlias, del bool) error
	// AddInstruments registers new instruments of the catalog with their SIDs in the master, under the
	// allocator's ensure lock.
	AddInstruments(ctx context.Context, q *storage.Queries, state *Catalog, arg []*orm.Instrument) (int64, error)
	// ReservationLease holds off other local writers of SID reservations until released.
	ReservationLease(ctx context.Context, q *storage.Queries, allocator *SIDAllocator) (func() error, error)
	// WriteRuleVersion stores a historical instrument version (rule history) at ins.Ver; the current row is
	// untouched and a version of the same time is replaced.
	WriteRuleVersion(ctx context.Context, q *storage.Queries, ins *orm.Instrument) error
	// AwaitRuleVersions waits until the written historical versions can be read back (QuestDB; PG returns at
	// once).
	AwaitRuleVersions(ctx context.Context, q *storage.Queries, written []*orm.Instrument) error
}

// CatalogBackend is the Backend with the instrument-master operations.
type CatalogBackend interface {
	storage.Backend
	CatalogOps
}

// catalogBackend is the instrument-master side of the storage's backend.
func catalogBackendOf(s *storage.Storage) CatalogBackend {
	switch b := s.Backend().(type) {
	case *storage.PgBackend:
		return pgCatalog{b}
	case *storage.QuestBackend:
		return questCatalog{b}
	}
	return nil
}

func (q Store) catalogBackend() CatalogBackend { return catalogBackendOf(q.Store) }
