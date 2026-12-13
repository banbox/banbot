package series

import (
	"context"
	"fmt"
	"sort"

	"github.com/banbox/banbot/orm"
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
func (q Store) ReadBarProjectionSchema(ctx context.Context, ins *orm.Instrument, timeframe string, fields []string) (KlineProjectionSchema, error) {
	fam := ins.BarFamily()
	if q.Queries == nil || q.Store == nil || q.DB == nil {
		return KlineProjectionSchema{}, fmt.Errorf("kline schema requires an explicit storage query")
	}
	if err := ctx.Err(); err != nil {
		return KlineProjectionSchema{}, err
	}
	if _, err := orm.NormalizeSubscription(orm.Subscription{Source: orm.SeriesSourceKline, TimeFrame: timeframe, Ins: &orm.Instrument{ID: 1, Symbol: "schema"}, Fields: fields}); err != nil {
		return KlineProjectionSchema{}, err
	}
	table, _, _ := orm.ResolveBarTable(fam, timeframe)
	if table == "" {
		return KlineProjectionSchema{}, fmt.Errorf("kline schema has no physical table for %s", timeframe)
	}
	available := map[string]KlineSchemaField{}
	be := q.SeriesBackend()
	timeColumn := be.BarTimeColumn()
	columns, err := be.TableColumns(ctx, q.Queries, table)
	if err != nil {
		return KlineProjectionSchema{}, err
	}
	for _, column := range columns {
		nullability := column.Nullability
		if nullability == "" {
			nullability = "questdb-type-specific-null"
		}
		available[column.Name] = KlineSchemaField{column.Name, be.SchemaTypeName(column.Type), nullability}
	}
	selected := orm.MergeSeriesFields([]string{"sid", timeColumn}, fam.ResolveFields(fields))
	sort.Strings(selected)
	schema := KlineProjectionSchema{Source: orm.SeriesSourceKline, TimeFrame: timeframe, Table: table}
	for _, name := range selected {
		field, ok := available[name]
		if !ok || field.Type == "" {
			return KlineProjectionSchema{}, fmt.Errorf("kline schema %s has no typed field %s", table, name)
		}
		schema.Fields = append(schema.Fields, field)
	}
	return schema, nil
}
