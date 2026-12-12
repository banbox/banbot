package orm

import (
	"context"
	"errors"
	"strconv"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

func (b *pgBackend) WriteCycle(ctx context.Context, q *Queries, spec *TableSpec, scope any, _ string,
	plan func(r *Queries) (func(w *Queries) (int, *errs.Error), error)) (int, *errs.Error) {
	written := 0
	err := q.inPgTx(ctx, func(tx *Queries) error {
		// Serializes the writers of this scope across processes for the length of the transaction.
		if _, err := tx.db.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('`+spec.Pg+`'), $1)`, scope); err != nil {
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

func (b *pgBackend) DeleteWhere(ctx context.Context, q *Queries, spec *TableSpec, f CurrentFilter) (bool, error) {
	if spec.PgSoftDelete {
		return false, nil
	}
	var args []any
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	conds := append(renderConds(f.Keys, arg), renderConds(f.Facts, arg)...)
	_, err := q.db.Exec(ctx, "DELETE FROM "+spec.Pg+whereOf(conds), args...)
	return true, err
}

func (b *pgBackend) FingerprintSQL(spec *TableSpec) string {
	return `SELECT count(*)::bigint, sum(hashtext(` + textConcat(spec.ColNames()) + `)::bigint)::bigint FROM ` + spec.Pg
}
