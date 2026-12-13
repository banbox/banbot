package seriestest

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type TransferWriteTx struct {
	pgx.Tx
	Schema  []series.KlineSchemaField
	Cols    []string
	Values  [][]any
	Execs   []string
	Batches []int
}

func (d *TransferWriteTx) Exec(_ context.Context, sql string, _ ...interface{}) (pgconn.CommandTag, error) {
	d.Execs = append(d.Execs, sql)
	return pgconn.NewCommandTag("OK"), nil
}

func (d *TransferWriteTx) Query(_ context.Context, _ string, _ ...interface{}) (pgx.Rows, error) {
	var rows [][]any
	for _, f := range d.Schema {
		rows = append(rows, []any{f.Name, f.Type, true})
	}
	return ormtest.NewInterfaceRows(rows), nil
}

func (d *TransferWriteTx) CopyFrom(_ context.Context, _ pgx.Identifier, cols []string, src pgx.CopyFromSource) (int64, error) {
	d.Cols = cols
	before := len(d.Values)
	defer func() { d.Batches = append(d.Batches, len(d.Values)-before) }()
	for src.Next() {
		v, e := src.Values()
		if e != nil {
			return 0, e
		}
		d.Values = append(d.Values, append([]any(nil), v...))
	}
	return int64(len(d.Values)), src.Err()
}

type TransferContextTx struct {
	TransferWriteTx
	Calls        []ormtest.TransferContextCall
	Block        chan struct{}
	Duplicate    bool
	CancelCommit context.CancelFunc
	copies       int
}

func (d *TransferContextTx) record(name string, ctx context.Context) {
	deadline, _ := ctx.Deadline()
	d.Calls = append(d.Calls, ormtest.TransferContextCall{Name: name, Ctx: ctx, Err: ctx.Err(), Deadline: deadline})
}

func (d *TransferContextTx) Exec(ctx context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	d.record(sql, ctx)
	if err := ctx.Err(); err != nil {
		return pgconn.CommandTag{}, err
	}
	return d.TransferWriteTx.Exec(ctx, sql, args...)
}

func (d *TransferContextTx) CopyFrom(ctx context.Context, table pgx.Identifier, cols []string, src pgx.CopyFromSource) (int64, error) {
	d.record("COPY", ctx)
	d.copies++
	if d.Block != nil {
		close(d.Block)
		<-ctx.Done()
		return 0, ctx.Err()
	}
	if d.Duplicate && d.copies == 1 {
		return 0, fmt.Errorf("duplicate key")
	}
	return d.TransferWriteTx.CopyFrom(ctx, table, cols, src)
}

func (d *TransferContextTx) Commit(ctx context.Context) error {
	d.record("COMMIT", ctx)
	if d.CancelCommit != nil {
		d.CancelCommit()
	}
	return ctx.Err()
}

func (d *TransferContextTx) Rollback(ctx context.Context) error {
	d.record("ROLLBACK", ctx)
	return ctx.Err()
}

type TransferContextRoot struct {
	ormStorage.DBTX
	Tx       *TransferContextTx
	BeginCtx context.Context
}

func (d *TransferContextRoot) Begin(ctx context.Context) (pgx.Tx, error) {
	d.BeginCtx = ctx
	return d.Tx, ctx.Err()
}
