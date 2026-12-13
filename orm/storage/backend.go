package storage

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/jackc/pgx/v5"
)

// BackendKind names the database engine behind a Storage.
type BackendKind uint8

const (
	BackendPg BackendKind = iota + 1
	BackendQuest
)

func (k BackendKind) String() string {
	switch k {
	case BackendPg:
		return "timescale"
	case BackendQuest:
		return "questdb"
	}
	return "unknown"
}

// Dialect is the SQL vocabulary of a backend: everything that differs only in spelling.
type Dialect interface {
	Kind() BackendKind
	// Ident quotes an identifier.
	Ident(name string) string
	// Param is the placeholder of the n-th (1-based) bound argument.
	Param(n int) string
	// BoolLit is a boolean literal. QuestDB metadata tables write booleans as literals rather than bound
	// arguments.
	BoolLit(v bool) string
	// ColumnType is the DDL type of a column.
	ColumnType(c *ColSpec) string
	// LatestPerKey is a subquery returning the newest version of every key of an append-only table; where is an
	// optional condition on key columns, which commutes with the per-key reduction (it may be empty).
	LatestPerKey(table string, keys []string, orderCol, where string) string
	// ClassifyError maps a driver error of this engine to its orm.ErrKind (0: unclassified).
	ClassifyError(err error) orm.ErrKind
}

// Backend is a Dialect plus the operations whose implementation differs between engines: table DDL, versioned
// reads and appends, bulk insertion, read locks and the visibility waits of write-then-read. A Storage owns
// exactly one Backend; hot read paths bind it once at construction and never switch on the engine per row.
// Engine-specific optimizations (COPY, hypertables and advisory locks on PG; LATEST BY, SAMPLE BY, partitions,
// table swap and ILP on QuestDB) live behind it.
type Backend interface {
	Dialect
	MetaOps

	// DDL renders the statements that create spec's table (idempotent: CREATE ... IF NOT EXISTS).
	DDL(spec *TableSpec) []string
	// Table is the physical name of spec's table.
	Table(spec *TableSpec) string
	// HasTombstone reports whether rows of spec carry an is_deleted column on this backend.
	HasTombstone(spec *TableSpec) bool

	// ReadLock holds off replacement of table while the caller reads or appends it (QuestDB: the shared table
	// lease; PG: nothing).
	ReadLock(ctx context.Context, table string) (release func(), err error)
	// BeginWrite takes the read lock of spec's table and waits until every earlier write of it is readable, so
	// a read-plan-write cycle never plans from a stale read (QuestDB: the WAL is applied; PG: immediate).
	BeginWrite(ctx context.Context, q *Queries, spec *TableSpec, what string) (release func(), err error)
	// AwaitVersion waits until the version written last for a scope (rows of table whose scopeCol equals scope)
	// can be read back. A timeout is a retryable error: the versions stay written. PG returns immediately.
	AwaitVersion(ctx context.Context, q *Queries, spec *TableSpec, scopeCol string, scope any, want time.Time) error
	// AppendVersions writes rows (values in spec column order; deleted marks tombstones). QuestDB appends one
	// new version per row and returns the timestamp of each; PG upserts or deletes inside a transaction and
	// returns nil.
	AppendVersions(ctx context.Context, q *Queries, spec *TableSpec, rows [][]any, deleted []bool, opts AppendOpts) ([]time.Time, error)
	// SelectCurrent builds the read of the current row of every key that passes the filter.
	SelectCurrent(spec *TableSpec, cols []string, f CurrentFilter, tail string) (string, []any)

	// BulkInsert writes the rows of req into req.Table (PG: COPY; QuestDB: ILP with a parameterized INSERT
	// fallback) and returns how many were written. The write is asynchronous on QuestDB: callers that read the
	// rows back must wait for their visibility first.
	BulkInsert(ctx context.Context, q *Queries, req *BulkInsert) (int64, error)
}

// CurrentFilter selects the rows of a read of current versions. Key conditions only touch key columns, so they
// commute with the per-key reduction and run before it; fact conditions run on the reduced rows.
type CurrentFilter struct {
	Keys  []CondFn
	Facts []CondFn
	// Tombstones includes removed rows (marked deleted) in the result.
	Tombstones bool
}

// CondFn renders one SQL condition, binding its arguments through arg (which returns the placeholder).
type CondFn func(arg func(any) string) string

// Eq is the condition col = value.
func Eq(col string, value any) CondFn {
	return func(arg func(any) string) string { return col + " = " + arg(value) }
}

// Cmp is the condition col op value for a comparison operator such as ">=".
func Cmp(col, op string, value any) CondFn {
	return func(arg func(any) string) string { return col + " " + op + " " + arg(value) }
}

// InInts is the condition col IN (v1,v2,...) with the numbers written inline.
func InInts(col string, vals []int32) CondFn {
	return func(func(any) string) string {
		var b strings.Builder
		b.WriteString(col)
		b.WriteString(" IN (")
		for i, v := range vals {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strconv.FormatInt(int64(v), 10))
		}
		b.WriteByte(')')
		return b.String()
	}
}

// Raw is a condition with the given text and no arguments.
func Raw(text string) CondFn { return func(func(any) string) string { return text } }

// Backend returns the dialect-aware operations of this storage. It is resolved once per Storage.
func (s *Storage) Backend() Backend {
	s.backendOnce.Do(func() {
		if s.QuestDB {
			s.backend = &QuestBackend{S: s}
		} else {
			s.backend = &PgBackend{S: s}
		}
	})
	return s.backend
}

// backend is the Backend of the storage this handle belongs to.
func (q *Queries) Backend() Backend { return q.Store.Backend() }

// Kind is the engine of the storage.
func (s *Storage) Kind() BackendKind { return s.Backend().Kind() }

// dialectBase holds the spelling the two engines share.
type dialectBase struct{}

func (dialectBase) Ident(name string) string { return pgx.Identifier{name}.Sanitize() }

func (dialectBase) Param(n int) string { return "$" + strconv.Itoa(n) }

func (dialectBase) BoolLit(v bool) string { return BoolLit(v) }

// renderConds renders conds with their arguments bound through arg.
func renderConds(conds []CondFn, arg func(any) string) []string {
	parts := make([]string, 0, len(conds))
	for _, c := range conds {
		parts = append(parts, c(arg))
	}
	return parts
}

func whereOf(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(parts, " AND ")
}
