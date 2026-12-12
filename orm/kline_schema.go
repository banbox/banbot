package orm

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/banbox/banbot/orm/qdbx"
)

// KlineSchemaField retains physical type and nullability information. QuestDB
// uses type-specific null sentinels rather than PostgreSQL NOT NULL constraints.
type KlineSchemaField struct {
	Name, Type, Nullability string
}

type KlineProjectionSchema struct {
	Source, TimeFrame, Table string
	Fields                   []KlineSchemaField
}

// ReadBarProjectionSchema describes the physical projection of the bars of ins (nil: the default family) with the
// same table resolution as the kline readers. It requires an explicit backend owner and performs no schema
// writes. An empty field list is every column of the family; a requested extension column must exist on that
// family's table, whatever the tables of the other families carry.
func (q *Queries) ReadBarProjectionSchema(ctx context.Context, ins *Instrument, timeframe string, fields []string) (KlineProjectionSchema, error) {
	fam := ins.BarFamily()
	if q == nil || q.storage == nil || q.db == nil {
		return KlineProjectionSchema{}, fmt.Errorf("kline schema requires an explicit storage query")
	}
	if err := ctx.Err(); err != nil {
		return KlineProjectionSchema{}, err
	}
	if _, err := NormalizeSubscription(Subscription{Source: SeriesSourceKline, TimeFrame: timeframe, Ins: &Instrument{ID: 1, Symbol: "schema"}, Fields: fields}); err != nil {
		return KlineProjectionSchema{}, err
	}
	table, _, _ := resolveBarTable(fam, timeframe)
	if table == "" {
		return KlineProjectionSchema{}, fmt.Errorf("kline schema has no physical table for %s", timeframe)
	}
	available := map[string]KlineSchemaField{}
	timeColumn := "time"
	if q.isQuestDB() {
		timeColumn = "ts"
		columns, err := qdbx.QueryColumns(ctx, q.db, table)
		if err != nil {
			return KlineProjectionSchema{}, err
		}
		for _, column := range columns {
			available[column.Name] = KlineSchemaField{column.Name, strings.ToUpper(strings.TrimSpace(column.Type)), "questdb-type-specific-null"}
		}
	} else {
		rows, err := q.db.Query(ctx, `SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), NOT a.attnotnull
FROM pg_catalog.pg_attribute a
WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum`, table)
		if err != nil {
			return KlineProjectionSchema{}, err
		}
		defer rows.Close()
		for rows.Next() {
			var name, physicalType string
			var nullable bool
			if err := rows.Scan(&name, &physicalType, &nullable); err != nil {
				return KlineProjectionSchema{}, err
			}
			nullability := "not-null"
			if nullable {
				nullability = "nullable"
			}
			available[name] = KlineSchemaField{name, strings.ToLower(strings.TrimSpace(physicalType)), nullability}
		}
		if err := rows.Err(); err != nil {
			return KlineProjectionSchema{}, err
		}
	}
	selected := MergeSeriesFields([]string{"sid", timeColumn}, fam.ResolveFields(fields))
	sort.Strings(selected)
	schema := KlineProjectionSchema{Source: SeriesSourceKline, TimeFrame: timeframe, Table: table}
	for _, name := range selected {
		field, ok := available[name]
		if !ok || field.Type == "" {
			return KlineProjectionSchema{}, fmt.Errorf("kline schema %s has no typed field %s", table, name)
		}
		schema.Fields = append(schema.Fields, field)
	}
	return schema, nil
}
