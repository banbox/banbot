package orm

import (
	"context"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

func (b *questBackend) WriteCycle(ctx context.Context, q *Queries, spec *TableSpec, _ any, what string,
	plan func(r *Queries) (func(w *Queries) (int, *errs.Error), error)) (int, *errs.Error) {
	release, err := b.BeginWrite(ctx, q, spec, what)
	if err != nil {
		return 0, NewDbErr(core.ErrDbReadFail, err)
	}
	defer release()
	write, err := plan(q)
	if err != nil {
		return 0, NewDbErr(core.ErrDbReadFail, err)
	}
	if write == nil {
		return 0, nil
	}
	return write(q)
}

func (b *questBackend) DeleteWhere(context.Context, *Queries, *TableSpec, CurrentFilter) (bool, error) {
	return false, nil
}

func (b *questBackend) FingerprintSQL(spec *TableSpec) string {
	return `SELECT count(), cast(max(ts) as long) FROM ` + spec.Quest
}
