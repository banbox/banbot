package storage

import (
	"context"

	"github.com/banbox/banbot/orm"
	"github.com/jackc/pgx/v5"
)

type KlineSchemaDB struct {
	DBTX
	Rows func() [][]any
}

func (d *KlineSchemaDB) Query(ctx context.Context, _ string, _ ...interface{}) (pgx.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return orm.NewInterfaceRows(d.Rows()), nil
}
