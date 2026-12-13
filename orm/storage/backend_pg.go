package storage

import (
	"context"
	"strconv"
	"strings"
	"time"
)

// pgBackend is the TimescaleDB / PostgreSQL Backend. Tables are mutable: a key has one row, written inside a
// transaction, so no write needs a visibility wait.
type PgBackend struct {
	dialectBase
	S *Storage
}

func (*PgBackend) Kind() BackendKind { return BackendPg }

func (*PgBackend) ColumnType(c *ColSpec) string { return pgType(c) }

func (b *PgBackend) LatestPerKey(table string, keys []string, orderCol, where string) string {
	list := strings.Join(keys, ", ")
	return "SELECT DISTINCT ON (" + list + ") * FROM " + table + where + " ORDER BY " + list + ", " + orderCol + " DESC"
}

func (b *PgBackend) Table(spec *TableSpec) string { return spec.Pg }

func (b *PgBackend) HasTombstone(spec *TableSpec) bool { return spec.PgSoftDelete }

func (b *PgBackend) DDL(spec *TableSpec) []string { return spec.pgDDL(b) }

func (b *PgBackend) ReadLock(context.Context, string) (func(), error) { return func() {}, nil }

func (b *PgBackend) BeginWrite(context.Context, *Queries, *TableSpec, string) (func(), error) {
	return func() {}, nil
}

func (b *PgBackend) AwaitVersion(context.Context, *Queries, *TableSpec, string, any, time.Time) error {
	return nil
}

func (b *PgBackend) SelectCurrent(spec *TableSpec, cols []string, f CurrentFilter, tail string) (string, []any) {
	var args []any
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	conds := renderConds(f.Keys, arg)
	conds = append(conds, renderConds(f.Facts, arg)...)
	if spec.PgSoftDelete && !f.Tombstones {
		conds = append(conds, "is_deleted = false")
	}
	return "SELECT " + strings.Join(cols, ", ") + " FROM " + spec.Pg + whereOf(conds) + tail, args
}

// upsertSQL is the statement that saves one row of spec; its arguments are the column values in spec order
// (plus is_deleted on soft-delete tables).
func (b *PgBackend) UpsertSQL(spec *TableSpec) string { return b.InsertSQL(spec, false) }

// insertSQL is upsertSQL, or with insertOnly a plain INSERT: a duplicate key is an error.
func (b *PgBackend) InsertSQL(spec *TableSpec, insertOnly bool) string {
	cols := spec.ColNames()
	if spec.PgSoftDelete {
		cols = append(cols, "is_deleted")
	}
	ph := make([]string, len(cols))
	for i := range cols {
		ph[i] = "$" + strconv.Itoa(i+1)
	}
	var sets []string
	for i := range spec.Cols {
		if !spec.Cols[i].Key {
			sets = append(sets, spec.Cols[i].Name+" = EXCLUDED."+spec.Cols[i].Name)
		}
	}
	if spec.PgSoftDelete {
		sets = append(sets, "is_deleted = EXCLUDED.is_deleted")
	}
	conflict := "ON CONFLICT (" + strings.Join(spec.KeyCols(), ", ") + ") DO "
	if len(sets) == 0 {
		conflict += "NOTHING"
	} else {
		conflict += "UPDATE SET " + strings.Join(sets, ", ")
	}
	if insertOnly {
		return "INSERT INTO " + spec.Pg + " (" + strings.Join(cols, ", ") + ")\nVALUES (" + strings.Join(ph, ", ") + ")"
	}
	return "INSERT INTO " + spec.Pg + " (" + strings.Join(cols, ", ") + ")\nVALUES (" + strings.Join(ph, ", ") + ")\n" + conflict
}

// deleteSQL removes one key of spec; its arguments are the key column values in spec order.
func (b *PgBackend) DeleteSQL(spec *TableSpec) string {
	var conds []string
	for _, key := range spec.KeyCols() {
		conds = append(conds, key+" = $"+strconv.Itoa(len(conds)+1))
	}
	return "DELETE FROM " + spec.Pg + " WHERE " + strings.Join(conds, " AND ")
}

func (b *PgBackend) AppendVersions(ctx context.Context, q *Queries, spec *TableSpec, rows [][]any, deleted []bool, opts AppendOpts) ([]time.Time, error) {
	upsert, del := b.InsertSQL(spec, opts.InsertOnly), b.DeleteSQL(spec)
	err := q.inPgTx(ctx, func(tx *Queries) error {
		for i, row := range rows {
			if deleted[i] && !spec.PgSoftDelete {
				keyArgs := make([]any, 0, 3)
				for c := range spec.Cols {
					if spec.Cols[c].Key {
						keyArgs = append(keyArgs, row[c])
					}
				}
				if _, err := tx.DB.Exec(ctx, del, keyArgs...); err != nil {
					return err
				}
				continue
			}
			args := row
			if spec.PgSoftDelete {
				args = append(append(make([]any, 0, len(row)+1), row...), deleted[i])
			}
			if _, err := tx.DB.Exec(ctx, upsert, args...); err != nil {
				return err
			}
		}
		return nil
	})
	return nil, err
}

func (b *PgBackend) BulkInsert(ctx context.Context, q *Queries, req *BulkInsert) (int64, error) {
	return PgCopyRows(ctx, q.DB, req)
}
