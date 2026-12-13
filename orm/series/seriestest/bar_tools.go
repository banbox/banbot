package seriestest

import (
	"context"
	"strings"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type BarTransferDB struct {
	pgx.Tx
	Schema  map[string][]series.KlineSchemaField // by table
	Queries []string
	Args    [][]any
	Execs   []string
	Copies  []ormtest.BarTransferCopy
}

func (d *BarTransferDB) Exec(_ context.Context, sql string, _ ...interface{}) (pgconn.CommandTag, error) {
	d.Execs = append(d.Execs, sql)
	return pgconn.NewCommandTag("OK"), nil
}

func (d *BarTransferDB) Query(_ context.Context, sql string, args ...interface{}) (pgx.Rows, error) {
	d.Queries = append(d.Queries, sql)
	d.Args = append(d.Args, args)
	var rows [][]any
	if strings.Contains(sql, "pg_attribute") {
		rows = append(rows, []any{"sid", "integer", false}, []any{"time", "bigint", false})
		for _, f := range d.Schema[args[0].(string)] {
			rows = append(rows, []any{f.Name, f.Type, f.Nullability != "not-null"})
		}
	}
	return ormtest.NewInterfaceRows(rows), nil
}

func (d *BarTransferDB) CopyFrom(_ context.Context, table pgx.Identifier, cols []string, src pgx.CopyFromSource) (int64, error) {
	cp := ormtest.BarTransferCopy{Table: strings.Join(table, "."), Cols: cols}
	for src.Next() {
		v, err := src.Values()
		if err != nil {
			return 0, err
		}
		cp.Rows = append(cp.Rows, append([]any(nil), v...))
	}
	d.Copies = append(d.Copies, cp)
	return int64(len(cp.Rows)), src.Err()
}

// barPgSchema is the PostgreSQL column list of a family table plus extension columns.
func BarPgSchema(fam *orm.BarFamily, extra ...series.KlineSchemaField) []series.KlineSchemaField {
	var out []series.KlineSchemaField
	for i, f := range fam.Fields {
		typ, null := "double precision", "nullable"
		if f.Type == "int" {
			typ = "bigint"
		}
		if i < len(orm.OhlcvBarFields) || f.ZeroFill {
			null = "not-null"
		}
		out = append(out, series.KlineSchemaField{Name: f.Name, Type: typ, Nullability: null})
	}
	return append(out, extra...)
}
