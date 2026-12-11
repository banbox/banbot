package ormo

import (
	"context"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

func connContext(ctx context.Context, path string, write bool) (*Queries, *orm.TrackedDB, *errs.Error) {
	db, err := orm.DbLiteContext(ctx, orm.DbTrades, path, write, 10000)
	if err != nil {
		return nil, nil, err
	}
	return New(db), db, nil
}

func (s *OrderState) BindTradesPath(path string) {
	s.tradesPath = path
}

func (s *OrderState) Conn(write bool) (*Queries, *orm.TrackedDB, *errs.Error) {
	return s.connContext(context.Background(), write)
}

func (s *OrderState) ReadConn(ctx context.Context) (*Queries, *orm.TrackedDB, *errs.Error) {
	return s.connContext(ctx, false)
}

func (s *OrderState) connContext(ctx context.Context, write bool) (*Queries, *orm.TrackedDB, *errs.Error) {
	if s == nil || s.tradesPath == "" {
		return nil, nil, errs.NewMsg(core.ErrDbConnFail, "runtime trades database path is required")
	}
	return connContext(ctx, s.tradesPath, write)
}
