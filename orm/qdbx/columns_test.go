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
	if got.Name != "metric" || got.Type != "DOUBLE" || !got.Designated || !got.UpsertKey || got.IndexBlockCapacity != 256 {
		t.Fatalf("reordered metadata decoded incorrectly: %+v", got)
	}
}
