package qdbx

import (
	"errors"
	"fmt"
	"strings"
)

func BuildCompactRewriteSQL(tmpTable, sourceTable string, meta *CompactSpec, columns []Column) (string, error) {
	if meta == nil {
		return "", fmt.Errorf("compact metadata is nil for table %s", sourceTable)
	}
	if !HasColumn(columns, "is_deleted") {
		return "", fmt.Errorf("questdb compact table %s has no is_deleted column", sourceTable)
	}
	if deletedType, _ := ColumnType(columns, "is_deleted"); !strings.EqualFold(deletedType, "BOOLEAN") {
		return "", fmt.Errorf("questdb compact table %s has non-boolean is_deleted column type %q", sourceTable, deletedType)
	}
	designated, upsertKeys, err := RewriteSchema(columns)
	if err != nil {
		return "", fmt.Errorf("compact schema for %s: %w", sourceTable, err)
	}
	latestBy, err := quoteIdentifierList(meta.LatestByKeys, columns)
	if err != nil {
		return "", fmt.Errorf("compact latest-by keys for %s: %w", sourceTable, err)
	}
	partitionBy, err := ValidatePartitionBy(meta.PartitionBy)
	if err != nil {
		return "", err
	}
	selectCols, err := columnSelect(columns)
	if err != nil {
		return "", fmt.Errorf("compact schema properties for %s: %w", sourceTable, err)
	}
	sqlText := fmt.Sprintf(`CREATE TABLE %s AS (
  SELECT %s
  FROM (SELECT * FROM %s LATEST BY %s)
  WHERE coalesce(%s, false) = false

)`,
		quoteIdent(tmpTable),
		selectCols,
		quoteIdent(sourceTable),
		latestBy,
		quoteIdent("is_deleted"),
	)
	sqlText += fmt.Sprintf(" TIMESTAMP(%s) PARTITION BY %s WAL", quoteIdent(designated), partitionBy)
	if len(upsertKeys) > 0 {
		sqlText += fmt.Sprintf("\nDEDUP UPSERT KEYS(%s)", strings.Join(upsertKeys, ", "))
	}
	return sqlText, nil
}

func columnNames(columns []Column) []string {
	names := make([]string, len(columns))
	for i, column := range columns {
		names[i] = quoteIdent(column.Name)
	}
	return names
}

func BuildRewriteSQL(tmpTable, sourceTable, predicate, partitionBy, timeColumn string, columns []Column) (string, error) {
	designated, upsertKeys, err := RewriteSchema(columns)
	if err != nil {
		return "", err
	}
	if timeColumn != "" && strings.TrimSpace(timeColumn) != designated {
		return "", fmt.Errorf("rewrite time column %q does not match designated snapshot column %q", timeColumn, designated)
	}
	partitionBy, err = ValidatePartitionBy(partitionBy)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(predicate) == "" {
		return "", errors.New("questdb rewrite predicate is empty")
	}
	selectCols, err := columnSelect(columns)
	if err != nil {
		return "", fmt.Errorf("questdb rewrite schema properties: %w", err)
	}
	sqlText := fmt.Sprintf(`CREATE TABLE %s AS (
  SELECT %s
  FROM %s
  WHERE %s
)`,
		quoteIdent(tmpTable),
		selectCols,
		quoteIdent(sourceTable),
		predicate,
	)
	sqlText += fmt.Sprintf(" TIMESTAMP(%s) PARTITION BY %s WAL", quoteIdent(designated), partitionBy)
	if len(upsertKeys) > 0 {
		sqlText += fmt.Sprintf("\nDEDUP UPSERT KEYS(%s)", strings.Join(upsertKeys, ", "))
	}
	return sqlText, nil
}
