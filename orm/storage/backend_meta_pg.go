package storage

import (
	"context"
	"errors"
	"strconv"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

func (b *PgBackend) WriteCycle(ctx context.Context, q *Queries, spec *TableSpec, scope any, _ string,
	plan func(r *Queries) (func(w *Queries) (int, *errs.Error), error)) (int, *errs.Error) {
	written := 0
	err := q.inPgTx(ctx, func(tx *Queries) error {
		// Serializes the writers of this scope across processes for the length of the transaction.
		if _, err := tx.DB.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('`+spec.Pg+`'), $1)`, scope); err != nil {
			return err
		}
		write, err := plan(tx)
		if err != nil || write == nil {
			return err
		}
		n, werr := write(tx)
		if werr != nil {
			return werr
		}
		written = n
		return nil
	})
	if err != nil {
		var coded *errs.Error
		if errors.As(err, &coded) {
			return 0, coded
		}
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	return written, nil
}

func (b *PgBackend) DeleteWhere(ctx context.Context, q *Queries, spec *TableSpec, f CurrentFilter) (bool, error) {
	if spec.PgSoftDelete {
		return false, nil
	}
	var args []any
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	conds := append(renderConds(f.Keys, arg), renderConds(f.Facts, arg)...)
	_, err := q.DB.Exec(ctx, "DELETE FROM "+spec.Pg+whereOf(conds), args...)
	return true, err
}

func (b *PgBackend) FingerprintSQL(spec *TableSpec) string {
	return `SELECT count(*)::bigint, sum(hashtext(` + textConcat(spec.ColNames()) + `)::bigint)::bigint FROM ` + spec.Pg
}

func (b *PgBackend) TimeArg(ms int64) any { return ms }

func (b *PgBackend) TimeScan() (any, func() int64) {
	var ts int64
	return &ts, func() int64 { return ts }
}

func (b *PgBackend) JSONFloat(col, name string) string {
	return "(" + col + "->>'" + name + "')::float8"
}

func (b *PgBackend) JSONSelect(col string) string { return col + "::text" }

func (b *PgBackend) JSONParam(n int) string { return "$" + strconv.Itoa(n) + "::jsonb" }

func (b *PgBackend) InsertIgnoreTail(keys string) string {
	return " ON CONFLICT (" + keys + ") DO NOTHING"
}

func (b *PgBackend) InWriteTx(ctx context.Context, q *Queries, fn func(w *Queries) error) error {
	return q.inPgTx(ctx, fn)
}

func (b *PgBackend) AwaitApplied(context.Context, *Queries, string, string) error { return nil }

func (b *PgBackend) AwaitRow(context.Context, *Queries, string, string, []any, func() error) error {
	return nil
}

// FinAsOfSQL: a LATERAL top-1 per instrument over the (sid, ts) primary key, ordered by period end, then
// quarter-before-annual, then publication time.
func (b *PgBackend) FinAsOfSQL(cols, table, periodIn string, args []any, lower bool, sids []int32, _ bool) (string, []any) {
	lowerF := ""
	if lower {
		lowerF = " AND f.ts >= $2"
	}
	sql := "SELECT x.* FROM unnest($" + strconv.Itoa(len(args)+1) + "::int4[]) AS s(id) CROSS JOIN LATERAL (SELECT " +
		cols + " FROM " + table + " f WHERE f.sid = s.id AND f.ts <= $1" + lowerF + " AND " + periodIn +
		" ORDER BY f.period_end DESC, (f.period = 'quarter') DESC, f.ts DESC LIMIT 1) x"
	return sql, append(args, sids)
}

func (b *PgBackend) TimeWindowStats(ctx context.Context, q *Queries, table, where string, args []any) (rows, lastMS int64, err error) {
	err = q.DB.QueryRow(ctx, "SELECT count(*), coalesce(max(ts), 0) FROM "+table+where, args...).Scan(&rows, &lastMS)
	return rows, lastMS, err
}
