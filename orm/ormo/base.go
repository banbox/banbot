package ormo

import (
	"context"
	_ "embed"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banexg/errs"
)

// DBName is the name of the trade database (trades.db is its default file).
const DBName = "trades"

//go:embed sql/trade_schema.sql
var tradeSchema string

// tradeSource is the schema of the trade database.
func tradeSource() *sqlitex.Source {
	return &sqlitex.Source{Name: DBName, Schema: tradeSchema, Probe: "bottask"}
}

func connContext(ctx context.Context, reg *sqlitex.Registry, path string, write bool) (*Queries, *sqlitex.TrackedDB, *errs.Error) {
	db, err := reg.Open(ctx, tradeSource(), path, write, 10000)
	if err != nil {
		return nil, nil, err
	}
	return New(db), db, nil
}

// BindTradesPath sets the trade database file of this state.
func (s *OrderState) BindTradesPath(path string) {
	s.tradesPath = path
}

// BindSQLite makes the state open its trade database through reg, which then owns the pools. By default a state
// owns a private registry.
func (s *OrderState) BindSQLite(reg *sqlitex.Registry) {
	s.sqlite = reg
}

// SQLite is the registry that owns the trade database pools of this state.
func (s *OrderState) SQLite() *sqlitex.Registry { return s.sqlite }

func (s *OrderState) Conn(write bool) (*Queries, *sqlitex.TrackedDB, *errs.Error) {
	return s.connContext(context.Background(), write)
}

func (s *OrderState) ReadConn(ctx context.Context) (*Queries, *sqlitex.TrackedDB, *errs.Error) {
	return s.connContext(ctx, false)
}

func (s *OrderState) connContext(ctx context.Context, write bool) (*Queries, *sqlitex.TrackedDB, *errs.Error) {
	if s == nil || s.tradesPath == "" || s.sqlite == nil {
		return nil, nil, errs.NewMsg(core.ErrDbConnFail, "runtime trades database path is required")
	}
	return connContext(ctx, s.sqlite, s.tradesPath, write)
}
