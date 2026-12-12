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
}

// textConcat joins the columns of spec as text with ':' between them, for a PG content hash.
func textConcat(cols []string) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = c + "::text"
	}
	return strings.Join(parts, " || ':' || ")
}
