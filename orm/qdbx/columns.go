package qdbx

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Column describes one column of a QuestDB table as reported by table_columns().
type Column struct {
	Name                  string
	Type                  string
	Indexed               bool
	IndexBlockCapacity    int64
	SymbolCached          bool
	SymbolCapacity        int64
	Designated            bool
	UpsertKey             bool
	IndexType             string
	IndexInclude          string
	columnPropertiesKnown bool
}

// QueryColumns lists the columns of a table with their QuestDB storage properties.
func QueryColumns(ctx context.Context, db DB, tableName string) ([]Column, error) {
	tableLiteral := strings.ReplaceAll(tableName, "'", "''")
	// QuestDB exposes different table_columns() schemas across releases. Query
	// the function as a whole so a server that has not added newer metadata
	// columns does not reject the projection before we can inspect its shape.
	rows, err := db.Query(ctx, fmt.Sprintf("SELECT * FROM table_columns('%s')", tableLiteral))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	descriptions := rows.FieldDescriptions()
	if len(descriptions) > 0 {
		return queryColumnsByName(rows, descriptions)
	}
	return queryColumnsPositionally(rows)
}

func queryColumnsByName(rows pgx.Rows, descriptions []pgconn.FieldDescription) ([]Column, error) {
	indexes := make(map[string]int, len(descriptions))
	for index, description := range descriptions {
		indexes[normalizeColumnField(string(description.Name))] = index
	}
	if _, ok := indexes["column"]; !ok {
		return nil, fmt.Errorf("questdb table_columns result has no column field")
	}
	if _, ok := indexes["type"]; !ok {
		return nil, fmt.Errorf("questdb table_columns result has no type field")
	}
	var columns []Column
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, fmt.Errorf("read QuestDB table_columns row: %w", err)
		}
		if len(values) != len(descriptions) {
			return nil, fmt.Errorf("questdb table_columns field count changed: got=%d want=%d", len(values), len(descriptions))
		}
		column, err := decodeColumn(values, indexes)
		if err != nil {
			return nil, err
		}
		column.IndexType = strings.TrimSpace(column.IndexType)
		column.IndexInclude = strings.TrimSpace(column.IndexInclude)
		columns = append(columns, dropUnindexedCapacity(column))
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return columns, nil
}

// dropUnindexedCapacity clears the index block capacity of a column without an index: QuestDB reports its
// default (256) for columns added by ALTER TABLE, which a rewrite of the table neither needs nor reproduces.
func dropUnindexedCapacity(column Column) Column {
	if !column.Indexed {
		column.IndexBlockCapacity = 0
	}
	return column
}

func queryColumnsPositionally(rows pgx.Rows) ([]Column, error) {
	const (
		legacyFieldCount         = 4
		propertyFieldCount       = 8
		questDBCurrentFieldCount = 9
		currentFieldCount        = 10
		questDBFieldCount        = 11
	)
	fieldCount := 0
	var columns []Column
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, fmt.Errorf("read QuestDB table_columns row: %w", err)
		}
		if fieldCount == 0 {
			fieldCount = len(values)
			if fieldCount != legacyFieldCount && fieldCount != propertyFieldCount && fieldCount != questDBCurrentFieldCount && fieldCount != currentFieldCount && fieldCount != questDBFieldCount {
				return nil, fmt.Errorf("questdb table_columns returned %d fields, expected %d, %d, %d, %d, or %d", fieldCount, legacyFieldCount, propertyFieldCount, questDBCurrentFieldCount, currentFieldCount, questDBFieldCount)
			}
		}
		if len(values) != fieldCount {
			return nil, fmt.Errorf("questdb table_columns field count changed: got=%d want=%d", len(values), fieldCount)
		}
		column, err := decodeColumnPositionally(values, fieldCount)
		if err != nil {
			return nil, err
		}
		column.IndexType = strings.TrimSpace(column.IndexType)
		column.IndexInclude = strings.TrimSpace(column.IndexInclude)
		columns = append(columns, dropUnindexedCapacity(column))
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return columns, nil
}

func normalizeColumnField(name string) string {
	name = strings.ToLower(strings.TrimSpace(name))
	name = strings.ReplaceAll(name, "_", "")
	return name
}

func decodeColumn(values []any, indexes map[string]int) (Column, error) {
	var column Column
	var err error
	column.Name, err = columnString(values, indexes, "column", true)
	if err != nil {
		return column, err
	}
	column.Type, err = columnString(values, indexes, "type", true)
	if err != nil {
		return column, err
	}
	column.Indexed, err = columnBool(values, indexes, "indexed")
	if err != nil {
		return column, err
	}
	column.IndexBlockCapacity, err = columnInt64(values, indexes, "indexblockcapacity")
	if err != nil {
		return column, err
	}
	column.SymbolCached, err = columnBool(values, indexes, "symbolcached")
	if err != nil {
		return column, err
	}
	column.SymbolCapacity, err = columnInt64(values, indexes, "symbolcapacity")
	if err != nil {
		return column, err
	}
	column.Designated, err = columnBool(values, indexes, "designated")
	if err != nil {
		return column, err
	}
	column.UpsertKey, err = columnBool(values, indexes, "upsertkey")
	if err != nil {
		return column, err
	}
	column.IndexType, err = columnString(values, indexes, "indextype", false)
	if err != nil {
		return column, err
	}
	column.IndexInclude, err = columnString(values, indexes, "indexinclude", false)
	if err != nil {
		return column, err
	}
	column.columnPropertiesKnown = hasColumnField(indexes, "indexed") || hasColumnField(indexes, "symbolcached")
	return column, nil
}

// columnSlot places one table_columns field: the result column index and the Column member it fills.
type columnSlot struct {
	index int
	dst   func(*Column) any
}

func slotIndexed(i int) columnSlot { return columnSlot{i, func(c *Column) any { return &c.Indexed }} }
func slotIdxBlock(i int) columnSlot {
	return columnSlot{i, func(c *Column) any { return &c.IndexBlockCapacity }}
}
func slotSymCached(i int) columnSlot {
	return columnSlot{i, func(c *Column) any { return &c.SymbolCached }}
}
func slotSymCap(i int) columnSlot {
	return columnSlot{i, func(c *Column) any { return &c.SymbolCapacity }}
}
func slotDesignated(i int) columnSlot {
	return columnSlot{i, func(c *Column) any { return &c.Designated }}
}
func slotUpsert(i int) columnSlot { return columnSlot{i, func(c *Column) any { return &c.UpsertKey }} }
func slotIdxType(i int) columnSlot {
	return columnSlot{i, func(c *Column) any { return &c.IndexType }}
}
func slotIdxInclude(i int) columnSlot {
	return columnSlot{i, func(c *Column) any { return &c.IndexInclude }}
}

// columnLayout maps the field count of a table_columns row (the name and type lead every layout) to its
// remaining fields; the 4-field layout predates the index properties.
func columnLayout(fieldCount int) (propertiesKnown bool, slots []columnSlot, ok bool) {
	switch fieldCount {
	case 4:
		return false, []columnSlot{slotDesignated(2), slotUpsert(3)}, true
	case 8:
		return true, []columnSlot{slotIndexed(2), slotIdxBlock(3), slotSymCached(4), slotSymCap(5), slotDesignated(6), slotUpsert(7)}, true
	case 9:
		return true, []columnSlot{slotIndexed(2), slotIdxBlock(3), slotSymCached(4), slotSymCap(5), slotDesignated(7), slotUpsert(8)}, true
	case 10:
		return true, []columnSlot{slotIndexed(2), slotIdxBlock(3), slotSymCached(4), slotSymCap(5), slotDesignated(6), slotUpsert(7), slotIdxType(8), slotIdxInclude(9)}, true
	case 11:
		return true, []columnSlot{slotIndexed(2), slotIdxBlock(3), slotSymCached(4), slotSymCap(5), slotDesignated(7), slotUpsert(8), slotIdxType(9), slotIdxInclude(10)}, true
	}
	return false, nil, false
}

func decodeColumnPositionally(values []any, fieldCount int) (Column, error) {
	var column Column
	if err := assignColumnValue(&column.Name, values[0]); err != nil {
		return column, fmt.Errorf("decode QuestDB table_columns name: %w", err)
	}
	if err := assignColumnValue(&column.Type, values[1]); err != nil {
		return column, fmt.Errorf("decode QuestDB table_columns type: %w", err)
	}
	known, slots, ok := columnLayout(fieldCount)
	if !ok {
		return column, fmt.Errorf("questdb table_columns returned unsupported field count %d", fieldCount)
	}
	column.columnPropertiesKnown = known
	for _, slot := range slots {
		if err := assignColumnValue(slot.dst(&column), values[slot.index]); err != nil {
			return column, fmt.Errorf("decode QuestDB table_columns row: %w", err)
		}
	}
	return column, nil
}

func hasColumnField(indexes map[string]int, name string) bool {
	_, ok := indexes[name]
	return ok
}

func columnString(values []any, indexes map[string]int, name string, required bool) (string, error) {
	index, ok := indexes[name]
	if !ok {
		if required {
			return "", fmt.Errorf("questdb table_columns result has no %s field", name)
		}
		return "", nil
	}
	return valueString(values[index])
}

func columnBool(values []any, indexes map[string]int, name string) (bool, error) {
	index, ok := indexes[name]
	if !ok || values[index] == nil {
		return false, nil
	}
	return valueBool(values[index])
}

func columnInt64(values []any, indexes map[string]int, name string) (int64, error) {
	index, ok := indexes[name]
	if !ok || values[index] == nil {
		return 0, nil
	}
	return valueInt64(values[index])
}

func valueString(value any) (string, error) {
	switch value := value.(type) {
	case nil:
		return "", nil
	case string:
		return value, nil
	case []byte:
		return string(value), nil
	default:
		return fmt.Sprint(value), nil
	}
}

func valueBool(value any) (bool, error) {
	if typed, ok := value.(bool); ok {
		return typed, nil
	}
	parsed, err := strconv.ParseBool(fmt.Sprint(value))
	if err != nil {
		return false, fmt.Errorf("parse bool %v: %w", value, err)
	}
	return parsed, nil
}

func valueInt64(value any) (int64, error) {
	if typed, ok := value.(int64); ok {
		return typed, nil
	}
	if typed, ok := value.(int32); ok {
		return int64(typed), nil
	}
	parsed, err := strconv.ParseInt(fmt.Sprint(value), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse integer %v: %w", value, err)
	}
	return parsed, nil
}

func assignColumnValue(target any, value any) error {
	switch output := target.(type) {
	case *string:
		var err error
		*output, err = valueString(value)
		return err
	case *bool:
		if value == nil {
			return nil
		}
		var err error
		*output, err = valueBool(value)
		return err
	case *int64:
		if value == nil {
			return nil
		}
		var err error
		*output, err = valueInt64(value)
		return err
	default:
		return fmt.Errorf("unsupported QuestDB table_columns target %T", target)
	}
}

func HasColumn(columns []Column, name string) bool {
	for _, column := range columns {
		if column.Name == name {
			return true
		}
	}
	return false
}

func ColumnType(columns []Column, name string) (string, bool) {
	for _, column := range columns {
		if column.Name == name {
			return strings.TrimSpace(column.Type), true
		}
	}
	return "", false
}

func RewriteSchema(columns []Column) (string, []string, error) {
	if len(columns) == 0 {
		return "", nil, errors.New("questdb rewrite schema is empty")
	}
	seen := make(map[string]struct{}, len(columns))
	var designated string
	upsertKeys := make([]string, 0, len(columns))
	for _, column := range columns {
		if strings.TrimSpace(column.Name) == "" {
			return "", nil, errors.New("questdb rewrite schema contains an empty column name")
		}
		if _, ok := seen[column.Name]; ok {
			return "", nil, fmt.Errorf("questdb rewrite schema contains duplicate column %q", column.Name)
		}
		seen[column.Name] = struct{}{}
		if strings.TrimSpace(column.Type) == "" {
			return "", nil, fmt.Errorf("questdb rewrite column %q has no type", column.Name)
		}
		if column.Designated {
			if designated != "" {
				return "", nil, fmt.Errorf("questdb rewrite schema has multiple designated columns: %q and %q", designated, column.Name)
			}
			designated = column.Name
		}
		if column.UpsertKey {
			upsertKeys = append(upsertKeys, quoteIdent(column.Name))
		}
	}
	if designated == "" {
		return "", nil, errors.New("questdb rewrite schema has no designated timestamp column")
	}
	return designated, upsertKeys, nil
}

func equalColumns(actual, expected []Column) bool {
	if len(actual) != len(expected) {
		return false
	}
	for i := range actual {
		left, right := actual[i], expected[i]
		if left.Name != right.Name ||
			left.Type != right.Type ||
			left.Indexed != right.Indexed ||
			left.IndexBlockCapacity != right.IndexBlockCapacity ||
			left.SymbolCached != right.SymbolCached ||
			left.SymbolCapacity != right.SymbolCapacity ||
			left.Designated != right.Designated ||
			left.UpsertKey != right.UpsertKey ||
			left.IndexType != right.IndexType ||
			left.IndexInclude != right.IndexInclude {
			return false
		}
	}
	return true
}

func columnPropertiesKnown(column Column) bool {
	return column.columnPropertiesKnown ||
		column.Indexed ||
		column.IndexBlockCapacity != 0 ||
		column.SymbolCached ||
		column.SymbolCapacity != 0 ||
		strings.TrimSpace(column.IndexType) != "" ||
		strings.TrimSpace(column.IndexInclude) != ""
}

func columnIndex(column Column, columns []Column) (string, error) {
	indexType := strings.ToUpper(strings.Join(strings.Fields(column.IndexType), " "))
	hasIndexMetadata := column.Indexed || indexType != "" || strings.TrimSpace(column.IndexInclude) != "" || column.IndexBlockCapacity != 0
	if !column.Indexed {
		if hasIndexMetadata {
			return "", fmt.Errorf("questdb column %q has index properties but is not indexed", column.Name)
		}
		return "", nil
	}
	if column.IndexBlockCapacity < 0 {
		return "", fmt.Errorf("questdb column %q has invalid index block capacity %d", column.Name, column.IndexBlockCapacity)
	}
	switch indexType {
	case "", "BITMAP":
		indexType = "BITMAP"
	case "POSTING", "POSTING DELTA", "POSTING EF":
	default:
		return "", fmt.Errorf("questdb column %q has unsupported index type %q", column.Name, column.IndexType)
	}
	if indexType != "BITMAP" && column.IndexBlockCapacity != 0 {
		return "", fmt.Errorf("questdb posting index on column %q cannot specify index block capacity %d", column.Name, column.IndexBlockCapacity)
	}
	indexSQL := "INDEX"
	if indexType != "BITMAP" {
		indexSQL += " TYPE " + indexType
	} else if column.IndexBlockCapacity > 0 {
		indexSQL += fmt.Sprintf(" CAPACITY %d", column.IndexBlockCapacity)
	}
	if include := strings.TrimSpace(column.IndexInclude); include != "" {
		if indexType == "BITMAP" {
			return "", fmt.Errorf("bitmap index on column %q cannot specify included columns", column.Name)
		}
		quoted, err := quoteIdentifierList(include, columns)
		if err != nil {
			return "", fmt.Errorf("index include list for column %q: %w", column.Name, err)
		}
		indexSQL += " INCLUDE (" + quoted + ")"
	}
	return indexSQL, nil
}

func columnCast(column Column, columns []Column) (string, error) {
	typeName := strings.ToUpper(strings.TrimSpace(column.Type))
	if typeName != "SYMBOL" {
		if column.Indexed || column.IndexBlockCapacity != 0 || column.SymbolCapacity != 0 || column.SymbolCached || strings.TrimSpace(column.IndexType) != "" || strings.TrimSpace(column.IndexInclude) != "" {
			return "", fmt.Errorf("questdb non-SYMBOL column %q has SYMBOL or index properties", column.Name)
		}
		return "", nil
	}
	if !columnPropertiesKnown(column) {
		return "", nil
	}
	if column.SymbolCapacity < 0 {
		return "", fmt.Errorf("questdb SYMBOL column %q has invalid symbol capacity %d", column.Name, column.SymbolCapacity)
	}
	typeDef := "SYMBOL"
	if columnPropertiesKnown(column) {
		if column.SymbolCapacity > 0 {
			typeDef += fmt.Sprintf(" CAPACITY %d", column.SymbolCapacity)
		}
		if column.SymbolCached {
			typeDef += " CACHE"
		} else {
			typeDef += " NOCACHE"
		}
	}
	indexSQL, err := columnIndex(column, columns)
	if err != nil {
		return "", err
	}
	if indexSQL != "" {
		typeDef += " " + indexSQL
	}
	return fmt.Sprintf("CAST(%s AS %s)", quoteIdent(column.Name), typeDef), nil
}

func columnSelect(columns []Column) (string, error) {
	selectCols := make([]string, 0, len(columns))
	for _, column := range columns {
		cast, err := columnCast(column, columns)
		if err != nil {
			return "", err
		}
		if cast == "" {
			selectCols = append(selectCols, quoteIdent(column.Name))
		} else {
			selectCols = append(selectCols, cast+" AS "+quoteIdent(column.Name))
		}
	}
	return strings.Join(selectCols, ", "), nil
}

func quoteIdentifierList(value string, columns []Column) (string, error) {
	parts := strings.Split(value, ",")
	quoted := make([]string, 0, len(parts))
	for _, part := range parts {
		name := strings.TrimSpace(part)
		if name == "" {
			return "", fmt.Errorf("questdb rewrite identifier list %q contains an empty item", value)
		}
		if !HasColumn(columns, name) {
			return "", fmt.Errorf("questdb rewrite identifier %q is absent from the schema snapshot", name)
		}
		quoted = append(quoted, quoteIdent(name))
	}
	return strings.Join(quoted, ", "), nil
}

func ValidatePartitionBy(value string) (string, error) {
	partition := strings.ToUpper(strings.TrimSpace(value))
	switch partition {
	case "NONE", "HOUR", "DAY", "WEEK", "MONTH", "YEAR":
		return partition, nil
	default:
		return "", fmt.Errorf("unsupported QuestDB partition unit %q", value)
	}
}
