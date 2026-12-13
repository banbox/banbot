package storage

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

// textConcat joins the columns of spec as text with ':' between them, for a PG content hash.
func textConcat(cols []string) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = c + "::text"
	}
	return strings.Join(parts, " || ':' || ")
}

// sameEngine reports whether two storages run the same database engine.
func (s *Storage) SameEngine(o *Storage) bool { return s.Kind() == o.Kind() }
