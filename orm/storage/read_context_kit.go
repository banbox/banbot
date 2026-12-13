package storage

import (
	"context"

	"github.com/jackc/pgx/v5"
)

type BlockedReaderDB struct {
	DBTX
	Entered, Closed chan struct{}
	Got             context.Context
}

func (d *BlockedReaderDB) Query(ctx context.Context, _ string, _ ...interface{}) (pgx.Rows, error) {
	d.Got = ctx
	close(d.Entered)
	defer close(d.Closed)
	<-ctx.Done()
	return nil, ctx.Err()
}
