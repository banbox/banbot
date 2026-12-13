// Package readmodel is the read-only catalog and coverage contract of the data store: what instruments exist, what
// stored data covers them, which trading sessions their calendars define and which tables hold fundamentals,
// group memberships and FX rates. It is the stable surface for tools that only look at a database (the
// `banbot tool symbols|markets|calendar|ranges|sid` commands, the web site, notebooks); none of them needs a
// runtime, a Catalog, exchange sessions or any RuntimeDeps.
//
// Compatibility promise (SchemaVersion 1):
//
//   - Every JSON field documented on a type of this package keeps its name, type and meaning. New fields are only
//     ever added, so a reader must ignore fields it does not know. A removal or a change of meaning bumps
//     SchemaVersion, which is the `schema_version` field of every command payload.
//   - Ordering is part of the contract: instruments by sid, coverage by (sid, table, timeframe), calendar days
//     by date, SID mappings by (scope, symbol).
//   - The column lists of Tables are the logical columns a reader can rely on in the physical tables of both
//     backends (TimescaleDB and QuestDB); columns may be added, never renamed or retyped within a SchemaVersion.
//   - Nothing here exposes a database URL, credential or file path.
//
// Both backends answer the same questions with the same results: the queries go through the backend-specific
// readers of orm/catalog, orm/series and orm/calendarstore, so QuestDB rows are the latest non-deleted versions.
package readmodel

import (
	"errors"
	"fmt"

	"github.com/banbox/banbot/orm/storage"
)

// SchemaVersion is the version of every payload of this package.
const SchemaVersion = 1

// Reader answers the read-model queries on one database handle. It never writes.
type Reader struct {
	q *storage.Queries
}

// On wraps a query handle. The handle needs no catalog, symbol source or exchange.
func On(q *storage.Queries) *Reader { return &Reader{q: q} }

// Queries is the underlying read handle, for callers that already work with the lower-level readers.
func (r *Reader) Queries() *storage.Queries { return r.q }

// Backend names the backend of the database: "questdb" or "timescale".
func (r *Reader) Backend() string {
	if r.q != nil && r.q.Store != nil && r.q.Store.IsQuestDB() {
		return BackendQuestDB
	}
	return BackendTimescale
}

// Backend names.
const (
	BackendQuestDB   = "questdb"
	BackendTimescale = "timescale"
)

// ErrArgument marks an error caused by the arguments of a query (bad cursor, limit out of range, unknown market),
// as opposed to a failure of the database.
var ErrArgument = errors.New("invalid argument")

func argError(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrArgument, fmt.Sprintf(format, args...))
}
