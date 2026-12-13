package storagetest

import (
	"context"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
)

type KlineSchemaDB struct {
	storage.DBTX
	Rows func() [][]any
}

func (d *KlineSchemaDB) Query(ctx context.Context, _ string, _ ...interface{}) (pgx.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return ormtest.NewInterfaceRows(d.Rows()), nil
}
