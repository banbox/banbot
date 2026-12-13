package storage

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// versionedLockKey identifies the writers of one scope of one versioned table.
type versionedLockKey struct {
	table string
	scope string
}

// VersionedSpec describes how a versioned table maps to a row type R with comparable logical key K.
type VersionedSpec[K comparable, R any] struct {
	Table *TableSpec
	// Scope is the key column that groups the rows one writer plans together (an instrument, a group, a
	// calendar). Writers of one scope are serialized per Storage and its newest version is the visibility probe.
	Scope string
	// ScopeOf is the scope of a row, for writes whose rows span several scopes (WriteMany); nil when every write
	// has one scope.
	ScopeOf func(*R) any
	// Key is the logical key of a row inside its scope.
	Key func(*R) K
	// Args are the column values of a row in Table.Cols order. Boolean columns must be bool.
	Args func(*R) []any
	// Scan decodes one result row. scan is Rows.Scan with the tombstone destination appended when the backend
	// has one; the destinations passed to it are those of the Select columns.
	Scan func(scan func(dest ...any) error, r *R) error
	// Select lists the columns a read returns (without is_deleted).
	Select []string
	// Deleted and SetDeleted read and write the tombstone flag of a row.
	Deleted    func(*R) bool
	SetDeleted func(*R, bool)
	// Less orders the rows of a write; nil keeps the order of the plan.
	Less func(a, b *R) int
	// Compacted marks tables the compact worker rewrites (see MarkCompact); history tables leave it false.
	Compacted bool
}

// VersionedTable is the shared implementation of the append-only metadata stores (corporate actions,
// memberships and their watermarks, calendars): one description generates the DDL of both backends, reads the
// current row of every key, and runs write cycles that plan from a read taken after the table is up to date,
// write, and return only when the written versions can be read back.
type VersionedTable[K comparable, R any] struct {
	spec VersionedSpec[K, R]
}

// NewVersionedTable validates spec and returns its table.
func NewVersionedTable[K comparable, R any](spec VersionedSpec[K, R]) *VersionedTable[K, R] {
	if err := spec.Table.Validate(); err != nil {
		panic(err)
	}
	return &VersionedTable[K, R]{spec: spec}
}

// Spec is the table description.
func (t *VersionedTable[K, R]) Spec() *TableSpec { return t.spec.Table }

// Name is the physical table name on the storage's backend.
func (t *VersionedTable[K, R]) Name(q *Queries) string { return q.Backend().Table(t.spec.Table) }

// Ensure creates the table on the backend b (idempotent).
func (t *VersionedTable[K, R]) Ensure(ctx context.Context, b Backend, db QuestExecer) error {
	for _, ddl := range b.DDL(t.spec.Table) {
		if _, err := db.Exec(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}

// Guard serializes the writers of one scope of this table inside the process.
func (t *VersionedTable[K, R]) Guard(q *Queries, scope any) func() {
	return q.Store.lockVersionedScope(t.spec.Table.Pg, scope)
}

func (s *Storage) lockVersionedScope(table string, scope any) func() {
	return s.versionedWrite.Lock(versionedLockKey{table: table, scope: fmt.Sprint(scope)})
}

// Current reads the current row of every key that passes the filter, tombstones included (marked deleted) when
// f.Tombstones. The table is read-locked against replacement.
func (t *VersionedTable[K, R]) Current(ctx context.Context, q *Queries, f CurrentFilter, tail string) ([]R, error) {
	b := q.Backend()
	unlock, err := b.ReadLock(ctx, b.Table(t.spec.Table))
	if err != nil {
		return nil, err
	}
	defer unlock()
	return t.CurrentPlain(ctx, q, f, tail)
}

// current is Current for a caller that already holds the read lock.
func (t *VersionedTable[K, R]) CurrentPlain(ctx context.Context, q *Queries, f CurrentFilter, tail string) ([]R, error) {
	b := q.Backend()
	cols := slices.Clone(t.spec.Select)
	tomb := b.HasTombstone(t.spec.Table)
	if tomb {
		cols = append(cols, "is_deleted")
	}
	sqlText, args := b.SelectCurrent(t.spec.Table, cols, f, tail)
	rows, err := q.DB.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []R
	for rows.Next() {
		var r R
		var deleted *bool
		scan := func(dest ...any) error {
			if tomb {
				dest = append(dest, &deleted)
			}
			return rows.Scan(dest...)
		}
		if err := t.spec.Scan(scan, &r); err != nil {
			return nil, err
		}
		t.spec.SetDeleted(&r, deleted != nil && *deleted)
		out = append(out, r)
	}
	return out, rows.Err()
}

// AppendOpts tunes how rows are appended as versions.
type AppendOpts struct {
	// Floor makes QuestDB stamp the versions after this time (a removal must outrank what it removes).
	Floor time.Time
	// InsertOnly makes PG insert instead of upsert: a duplicate key is an error. QuestDB versions every write.
	InsertOnly bool
}

// WriteVersions writes rows as new versions (tombstones where Deleted) and waits until the last of them can be read
// back. All rows must share one scope. It neither locks nor plans: use Write for a read-plan-write cycle.
func (t *VersionedTable[K, R]) WriteVersions(ctx context.Context, q *Queries, scope any, rows []R) (int, *errs.Error) {
	return t.write(ctx, q, rows, AppendOpts{}, func(*R) any { return scope })
}

// WriteMany is WriteVersions for rows of several scopes (VersionedSpec.ScopeOf): the call returns when the
// newest version of every scope can be read back.
func (t *VersionedTable[K, R]) WriteMany(ctx context.Context, q *Queries, rows []R, opts AppendOpts) (int, *errs.Error) {
	return t.write(ctx, q, rows, opts, t.spec.ScopeOf)
}

func (t *VersionedTable[K, R]) write(ctx context.Context, q *Queries, rows []R, opts AppendOpts, scopeOf func(*R) any) (int, *errs.Error) {
	if len(rows) == 0 {
		return 0, nil
	}
	if t.spec.Less != nil {
		slices.SortStableFunc(rows, func(a, b R) int { return t.spec.Less(&a, &b) })
	}
	b := q.Backend()
	vals := make([][]any, len(rows))
	deleted := make([]bool, len(rows))
	for i := range rows {
		vals[i] = t.spec.Args(&rows[i])
		deleted[i] = t.spec.Deleted(&rows[i])
	}
	stamps, err := b.AppendVersions(ctx, q, t.spec.Table, vals, deleted, opts)
	if err != nil {
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	// The newest version of every scope, in order of first appearance.
	var order []any
	last := make(map[any]time.Time, 1)
	for i := range rows {
		scope := scopeOf(&rows[i])
		if _, ok := last[scope]; !ok {
			order = append(order, scope)
		}
		if stamps != nil {
			last[scope] = stamps[i]
		} else {
			last[scope] = time.Time{}
		}
	}
	// The versions are written and stay written. Returning before they are readable would let the caller plan
	// the next change from the old rows, so a timeout is an error the caller retries; the retry writes nothing.
	for _, scope := range order {
		if err := b.AwaitVersion(ctx, q, t.spec.Table, t.spec.Scope, scope, last[scope]); err != nil {
			return len(rows), NewDbErr(core.ErrDbReadFail, err)
		}
	}
	return len(rows), nil
}

// Save is WriteVersions under the read lock of the table, for a single write that plans nothing.
func (t *VersionedTable[K, R]) Save(ctx context.Context, q *Queries, scope any, rows []R) (int, *errs.Error) {
	b := q.Backend()
	unlock, err := b.ReadLock(ctx, b.Table(t.spec.Table))
	if err != nil {
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	defer unlock()
	return t.WriteVersions(ctx, q, scope, rows)
}

// SaveMany is WriteMany under the read lock of the table, for a write that plans nothing.
func (t *VersionedTable[K, R]) SaveMany(ctx context.Context, q *Queries, rows []R, opts AppendOpts) (int, *errs.Error) {
	b := q.Backend()
	unlock, err := b.ReadLock(ctx, b.Table(t.spec.Table))
	if err != nil {
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	defer unlock()
	return t.WriteMany(ctx, q, rows, opts)
}

// Purge removes the current rows that pass the filter. A hard-delete backend deletes them in one statement
// (Backend.DeleteWhere); otherwise the rows are read and written back as tombstone versions stamped after floor,
// and the call returns when the tombstones can be read back. It returns how many rows were tombstoned: 0 when
// the backend deleted them itself.
func (t *VersionedTable[K, R]) Purge(ctx context.Context, q *Queries, f CurrentFilter, floor time.Time) (int, *errs.Error) {
	b := q.Backend()
	unlock, err := b.ReadLock(ctx, b.Table(t.spec.Table))
	if err != nil {
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	defer unlock()
	handled, err := b.DeleteWhere(ctx, q, t.spec.Table, f)
	if err != nil {
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	if handled {
		return 0, nil
	}
	f.Tombstones = false
	rows, err := t.CurrentPlain(ctx, q, f, "")
	if err != nil {
		return 0, NewDbErr(core.ErrDbReadFail, err)
	}
	if len(rows) == 0 {
		return 0, nil
	}
	for i := range rows {
		t.spec.SetDeleted(&rows[i], true)
	}
	n, werr := t.WriteMany(ctx, q, rows, AppendOpts{Floor: floor})
	if werr != nil {
		return n, NewDbErr(core.ErrDbExecFail, werr)
	}
	return n, nil
}

// WriteCycle runs one read-plan-write cycle for a scope under the backend's cycle guard (Backend.WriteCycle).
// plan receives the rows of the scope read with tail, tombstones included when asked, and returns the rows to
// write; an empty plan writes nothing. A visibility timeout after the write returns the written count with the
// error, so the caller knows the rows stay written.
func (t *VersionedTable[K, R]) WriteCycle(ctx context.Context, q *Queries, scope any, what string, opts AppendOpts, tombstones bool, tail string,
	plan func(stored []R) ([]R, error)) (int, *errs.Error) {
	return q.Backend().WriteCycle(ctx, q, t.spec.Table, scope, what, func(r *Queries) (func(w *Queries) (int, *errs.Error), error) {
		stored, err := t.CurrentPlain(ctx, r, CurrentFilter{Keys: []CondFn{Eq(t.spec.Scope, scope)}, Tombstones: tombstones}, tail)
		if err != nil {
			return nil, err
		}
		rows, err := plan(stored)
		if err != nil || len(rows) == 0 {
			return nil, err
		}
		return func(w *Queries) (int, *errs.Error) { return t.write(ctx, w, rows, opts, t.spec.ScopeOf) }, nil
	})
}

// Write runs one read-plan-write cycle for a scope. plan receives the current row of every key of the scope
// (tombstones included) and returns the rows to write; an empty plan writes nothing.
func (t *VersionedTable[K, R]) Write(ctx context.Context, q *Queries, scope any, plan func(stored map[K]R) []R) (int, *errs.Error) {
	if err := ctx.Err(); err != nil {
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	// One writer per scope of this storage: a writer never plans from rows another local writer has written
	// but the backend has not applied.
	defer t.Guard(q, scope)()
	b := q.Backend()
	release, err := b.BeginWrite(ctx, q, t.spec.Table, fmt.Sprintf("%s=%v", t.spec.Scope, scope))
	if err != nil {
		return 0, NewDbErr(core.ErrDbReadFail, err)
	}
	defer release()
	rows, err := t.CurrentPlain(ctx, q, CurrentFilter{Keys: []CondFn{Eq(t.spec.Scope, scope)}, Tombstones: true}, "")
	if err != nil {
		return 0, NewDbErr(core.ErrDbReadFail, err)
	}
	stored := make(map[K]R, len(rows))
	for i := range rows {
		stored[t.spec.Key(&rows[i])] = rows[i]
	}
	return t.WriteVersions(ctx, q, scope, plan(stored))
}

// MarkCompact tells the compact worker that n rows of the table became garbage. It does nothing for history
// tables (Compacted false) and on PG.
func (t *VersionedTable[K, R]) MarkCompact(q *Queries, n int) {
	if t.spec.Compacted {
		q.MarkTableForCompact(t.spec.Table.Quest, n)
	}
}
