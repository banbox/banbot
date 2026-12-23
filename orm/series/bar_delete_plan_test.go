package series

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
)

// planBarDelete is a pure function of the counted rows: it decides between nothing, truncate and rewrite.
func TestPlanBarDelete(t *testing.T) {
	counts := []sidRowCount{{1, 10}, {2, 20}, {3, 70}}
	cases := []struct {
		name      string
		counts    []sidRowCount
		del       map[int32]bool
		action    barDeleteAction
		valid     []string
		keep, rem int64
		predicate string
	}{
		{name: "empty table", counts: nil, del: map[int32]bool{1: true}, action: barDeleteNone},
		{name: "every sid deleted", counts: counts, del: map[int32]bool{1: true, 2: true, 3: true}, action: barDeleteTruncate, rem: 100},
		{name: "unknown sid keeps all rows", counts: counts, del: map[int32]bool{9: true}, action: barDeleteNone, valid: []string{"1", "2", "3"}, keep: 100},
		{name: "a small share is rewritten too", counts: counts, del: map[int32]bool{2: true}, action: barDeleteRewrite, valid: []string{"1", "3"}, keep: 80, rem: 20, predicate: `"sid" IN (1,3)`},
		{name: "exactly half is rewritten", counts: []sidRowCount{{1, 50}, {2, 50}}, del: map[int32]bool{1: true},
			action: barDeleteRewrite, valid: []string{"2"}, keep: 50, rem: 50, predicate: `"sid" IN (2)`},
		{name: "scan order is kept", counts: []sidRowCount{{7, 1}, {3, 1}, {5, 10}}, del: map[int32]bool{5: true},
			action: barDeleteRewrite, valid: []string{"7", "3"}, keep: 2, rem: 10, predicate: `"sid" IN (7,3)`},
		{name: "most rows deleted", counts: counts, del: map[int32]bool{3: true}, action: barDeleteRewrite,
			valid: []string{"1", "2"}, keep: 30, rem: 70, predicate: `"sid" IN (1,2)`},
	}
	for _, c := range cases {
		plan := planBarDelete(c.counts, c.del)
		if plan.action != c.action || !reflect.DeepEqual(plan.validSids, c.valid) || plan.keep != c.keep || plan.remove != c.rem ||
			plan.predicate != c.predicate {
			t.Fatalf("%s: plan = %+v", c.name, plan)
		}
		if plan.action == barDeleteRewrite {
			if want := len(c.valid); len(plan.keepCounts) != want {
				t.Fatalf("%s: keepCounts = %v", c.name, plan.keepCounts)
			}
			if plan.estSecs != 1 {
				t.Fatalf("%s: estSecs = %v, want the 1s floor", c.name, plan.estSecs)
			}
		}
	}
	// A large kept table is estimated at one million rows per second.
	big := planBarDelete([]sidRowCount{{1, 5_000_000}, {2, 6_000_000}}, map[int32]bool{2: true})
	if big.action != barDeleteRewrite || big.estSecs != 5 || big.ratio < 0.5 {
		t.Fatalf("big plan = %+v", big)
	}
}

// txnDriftDB reports a different WAL transaction for one table from its second probe on, as a table written by
// another process between the sid scan and the rewrite does.
type txnDriftDB struct {
	*ormtest.BarDelDB
	table  string
	probes int
}

func (db *txnDriftDB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if strings.HasPrefix(sql, "SELECT table_row_count, wal_pending_row_count, wal_txn, table_txn, table_suspended") && args[0] == db.table {
		db.probes++
		if db.probes > 1 {
			return ormtest.FakeRow{Vals: []any{int64(12), int64(0), int64(9), int64(9), false}}
		}
	}
	return db.BarDelDB.QueryRow(ctx, sql, args...)
}

// A table whose WAL transaction moved between the sid scan and the rewrite is not touched: the counts the plan
// was made from are stale, so nothing is created, renamed or dropped and the rows stay.
func TestDelKLinesStopsWhenSourceChangesAfterScan(t *testing.T) {
	storage0 := storagetest.TestStorage(t, true)
	stock := ormtest.BarFamilyTestIns[orm.BarFamilyStock]
	catalog := ormCatalog.NewCatalog()
	catalog.Cache(stock)
	inner := &ormtest.BarDelDB{MemQuestBarDB: ormtest.NewMemQuestBarDB()}
	for _, table := range orm.StoredBarTables() {
		inner.Tables[table] = map[int32]int64{}
	}
	inner.Tables["bar_stock_1m"] = map[int32]int64{stock.ID: 10, 500: 2}
	db := &txnDriftDB{BarDelDB: inner, table: "bar_stock_1m"}
	q := ormCatalog.On(storage0.NewQueries(db)).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage0))
	err := On(q).DelKLines(context.Background(), "1m", map[int32]bool{stock.ID: true})
	if err == nil || !strings.Contains(err.Error(), "source table changed during rewrite") {
		t.Fatalf("a source that moved after the scan was not reported: %v", err)
	}
	for _, sql := range inner.Execs {
		upper := strings.ToUpper(strings.TrimSpace(sql))
		if strings.HasPrefix(upper, "CREATE") || strings.HasPrefix(upper, "RENAME") || strings.HasPrefix(upper, "DROP") {
			t.Fatalf("destructive statement ran on a stale plan: %s", sql)
		}
	}
	if inner.Tables["bar_stock_1m"][stock.ID] != 10 || inner.Tables["bar_stock_1m"][500] != 2 {
		t.Fatalf("rows changed: %v", inner.Tables["bar_stock_1m"])
	}
}
