package storagetest

import (
	"context"
	"fmt"
	"testing"

	"github.com/banbox/banbot/orm/storage"
)

// realDBTableColumns lists the columns of a table on either backend.
func RealDBTableColumns(t *testing.T, ctx context.Context, q *storage.Queries, table string) map[string]bool {
	t.Helper()
	sql := fmt.Sprintf(`SELECT "column" FROM table_columns('%s')`, table)
	if !q.Store.IsQuestDB() {
		sql = fmt.Sprintf(`SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = '%s'`, table)
	}
	rows, err := q.DB.Query(ctx, sql)
	if err != nil {
		t.Fatalf("columns of %s: %v", table, err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		out[name] = true
	}
	if err := rows.Err(); err != nil || len(out) == 0 {
		t.Fatalf("columns of %s: %v %v", table, out, err)
	}
	return out
}

// realDBSRangeTables is the set of tbl values of the live sranges of a sid.
func RealDBSRangeTables(t *testing.T, ctx context.Context, q *storage.Queries, sid int32) map[string]bool {
	t.Helper()
	sql := `SELECT DISTINCT tbl FROM sranges WHERE sid = $1`
	if q.Store.IsQuestDB() {
		sql = `SELECT DISTINCT tbl FROM (SELECT * FROM sranges_q LATEST BY sid, tbl, timeframe, start_ms WHERE sid = $1) WHERE coalesce(is_deleted, false) = false`
	}
	rows, err := q.DB.Query(ctx, sql, sid)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var tbl string
		if err := rows.Scan(&tbl); err != nil {
			t.Fatal(err)
		}
		out[tbl] = true
	}
	return out
}
