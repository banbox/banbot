package catalog

import (
	"context"

	"github.com/banbox/banbot/core"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Conn acquires a connection from the storage the catalog is bound to.
func (s *Catalog) Conn(ctx context.Context) (*ormStorage.Queries, *pgxpool.Conn, *errs.Error) {
	storage := s.Storage()
	if storage == nil {
		return nil, nil, errs.NewMsg(core.ErrDbConnFail, "instrument catalog is not bound to storage")
	}
	q, conn, err := storage.Conn(ctx)
	if q != nil {
		q = On(q).WithSeriesCatalog(s)
	}
	return q, conn, err
}
