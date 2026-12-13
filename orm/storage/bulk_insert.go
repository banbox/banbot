package storage

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

// RowSource streams the rows of a bulk write without materializing them. Fill writes the values of the
// current row into dst (len(dst) is the column count of the write) and may be called once per Next; nil is
// NULL. Both backends consume it: PG through COPY, QuestDB through the ILP encoder or, when a value cannot be
// sent that way, a parameterized INSERT.
type RowSource interface {
	Next() bool
	Fill(dst []any)
	Err() error
}

// BulkInsert is one bulk write.
type BulkInsert struct {
	Table string
	Cols  []string
	// Types optionally declares the column types (zero entries are inferred from the values); it must be nil or
	// have one entry per column. QuestDB ILP coerces numbers to the declared type.
	Types []ColType
	// TimeCol is the index of the designated timestamp column in Cols (a time.Time value), or -1.
	TimeCol int
	// Rows restarts at the first row every time Source is called: the write may need a second pass (the INSERT
	// fallback after a failed ILP request).
	Source func() RowSource
	// Idempotent says rewriting rows that were already stored is harmless (the table deduplicates on its key).
	// Only then may a partially applied ILP write fall back to INSERT.
	Idempotent bool
}

// copySource adapts a RowSource to pgx.CopyFromSource, reusing one value buffer for every row.
type copySource struct {
	src RowSource
	buf []any
}

func (c *copySource) Next() bool { return c.src.Next() }

func (c *copySource) Values() ([]any, error) {
	clear(c.buf)
	c.src.Fill(c.buf)
	return c.buf, nil
}

func (c *copySource) Err() error { return c.src.Err() }

// pgCopyRows writes req with COPY.
func PgCopyRows(ctx context.Context, db DBTX, req *BulkInsert) (int64, error) {
	src := req.Source()
	return db.CopyFrom(ctx, pgx.Identifier{req.Table}, req.Cols, &copySource{src: src, buf: make([]any, len(req.Cols))})
}

// placeholderRows renders "($1,...,$n),($n+1,...)" for rows rows of cols columns. The strings are cached per
// storage: bulk writes repeat a handful of (cols, rows) shapes.
func (s *Storage) placeholderRows(cols, rows int) string {
	key := [2]int{cols, rows}
	if v, ok := s.placeholders.Load(key); ok {
		return v.(string)
	}
	buf := make([]byte, 0, rows*(cols*5+3))
	n := 1
	for r := 0; r < rows; r++ {
		if r > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, '(')
		for c := 0; c < cols; c++ {
			if c > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '$')
			buf = strconv.AppendInt(buf, int64(n), 10)
			n++
		}
		buf = append(buf, ')')
	}
	out := string(buf)
	s.placeholders.Store(key, out)
	return out
}

// insertRowsBatch is the number of rows of one parameterized INSERT.
const insertRowsBatch = 500

// questInsertRows writes req with parameterized multi-row INSERTs of insertRowsBatch rows.
func (s *Storage) questInsertRows(ctx context.Context, q *Queries, req *BulkInsert) (int64, error) {
	ncols := len(req.Cols)
	quoted := make([]string, ncols)
	for i, c := range req.Cols {
		quoted[i] = QuoteIdent(c)
	}
	head := "insert into " + QuoteIdent(req.Table) + " (" + strings.Join(quoted, ", ") + ") values "
	src := req.Source()
	args := make([]any, 0, insertRowsBatch*ncols)
	row := make([]any, ncols)
	var total int64
	flush := func(rows int) error {
		if rows == 0 {
			return nil
		}
		if _, err := q.DB.Exec(ctx, head+s.placeholderRows(ncols, rows), args...); err != nil {
			return err
		}
		total += int64(rows)
		args = args[:0]
		return nil
	}
	rows := 0
	for src.Next() {
		clear(row)
		src.Fill(row)
		args = append(args, row...)
		rows++
		if rows == insertRowsBatch {
			if err := flush(rows); err != nil {
				return total, err
			}
			rows = 0
		}
	}
	if err := src.Err(); err != nil {
		return total, err
	}
	return total, flush(rows)
}

func (r *BulkInsert) Validate() error {
	if r.Table == "" || len(r.Cols) == 0 || r.Source == nil {
		return fmt.Errorf("bulk insert needs a table, columns and a row source")
	}
	if r.Types != nil && len(r.Types) != len(r.Cols) {
		return fmt.Errorf("bulk insert into %s: %d types for %d columns", r.Table, len(r.Types), len(r.Cols))
	}
	return nil
}
