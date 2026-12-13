package storage

import (
	"context"
	"strings"

	"github.com/banbox/banbot/orm"
	"github.com/jackc/pgx/v5"
)

type TransferReadDB struct {
	DBTX
	queries []string
}

func (d *TransferReadDB) Query(_ context.Context, sql string, _ ...interface{}) (pgx.Rows, error) {
	d.queries = append(d.queries, sql)
	if strings.Contains(sql, "pg_attribute") {
		return orm.NewInterfaceRows([][]any{{"open", "double precision", false}, {"high", "double precision", false}, {"low", "double precision", false}, {"close", "double precision", false}, {"volume", "double precision", false}, {"quote", "double precision", true}, {"buy_volume", "double precision", true}, {"trade_num", "bigint", true}, {"custom", "text", true}}), nil
	}
	return orm.NewInterfaceRows(nil), nil
}
