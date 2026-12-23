package qdbx

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestQueryColumnsUsesFieldNamesWhenQuestDBReordersMetadata(t *testing.T) {
	rows := &rowsStub{
		rows: [][]any{{
			"DOUBLE",   // type
			"metric",   // column
			false,      // indexed
			int64(256), // index_block_capacity
			false,      // symbol_cached
			int64(0),   // symbol_capacity
			true,       // designated
			true,       // upsert_key
			"",         // index_type
			"",         // index_include
		}},
		idx:          -1,
		valuesErrAt:  -1,
		descriptions: fieldDescriptions("type", "column", "indexed", "index_block_capacity", "symbol_cached", "symbol_capacity", "designated", "upsert_key", "index_type", "index_include"),
	}
	db := &fakeDB{query: func(string, ...any) (pgx.Rows, error) { return rows, nil }}

	columns, err := QueryColumns(context.Background(), db, "series_q")
	if err != nil {
		t.Fatal(err)
	}
	if len(columns) != 1 {
		t.Fatalf("columns = %#v, want one column", columns)
	}
	got := columns[0]
	if got.Name != "metric" || got.Type != "DOUBLE" || !got.Designated || !got.UpsertKey || got.IndexBlockCapacity != 0 {
		t.Fatalf("reordered metadata decoded incorrectly: %+v", got)
	}
}

// A column added by ALTER TABLE reports a block capacity although it has no index; the table must stay
// rewritable (purge and compaction copy every column).
func TestRewriteSQLAcceptsAlterAddedColumns(t *testing.T) {
	rows := &rowsStub{rows: [][]any{
		{"ts", "TIMESTAMP", false, int64(0), false, int64(0), true, true, "", ""},
		{"sid", "INT", false, int64(0), false, int64(0), false, true, "", ""},
		{"ext", "DOUBLE", false, int64(256), false, int64(0), false, false, "", ""},
	}, idx: -1, valuesErrAt: -1, descriptions: fieldDescriptions("column", "type", "indexed", "indexBlockCapacity",
		"symbolCached", "symbolCapacity", "designated", "upsertKey", "indexType", "indexInclude")}
	db := &fakeDB{query: func(string, ...any) (pgx.Rows, error) { return rows, nil }}
	columns, err := QueryColumns(context.Background(), db, "bar_crypto_15m")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BuildRewriteSQL("tmp", "bar_crypto_15m", "1=1", "month", "ts", columns); err != nil {
		t.Fatal(err)
	}
}
