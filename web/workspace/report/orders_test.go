package report

import (
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

func order(symbol string, enterAt, exitAt int64, profit float64, short bool) *ormo.InOutOrder {
	return &ormo.InOutOrder{IOrder: &ormo.IOrder{Symbol: symbol, EnterAt: enterAt, ExitAt: exitAt, Profit: profit, Short: short}}
}

func TestOrderQueryFiltersSortsAndWindows(t *testing.T) {
	all := []*ormo.InOutOrder{
		order("BTC", 10, 20, 3, false), order("ETH", 5, 8, -1, true), order("BTC", 30, 40, 2, true), order("BTC", 50, 60, 1, false),
	}
	q := OrderQuery{Symbol: "BTC", StartMS: 15}
	got := q.Filter(all)
	// the first BTC order exits at 20 >= 15, so it overlaps the window
	if len(got) != 3 {
		t.Fatalf("filtered %d orders, want 3", len(got))
	}
	q.SortField, q.Descending = "profit", true
	q.Sort(got)
	if got[0].Profit != 3 || got[2].Profit != 1 {
		t.Fatalf("descending profit order = %v %v %v", got[0].Profit, got[1].Profit, got[2].Profit)
	}
	q.SortField, q.Descending = "direction", false
	q.Sort(got)
	if got[2].Short != true {
		t.Fatalf("longs must sort before shorts: %+v", got)
	}
	items, next := Window(got, 0, 2)
	if len(items) != 2 || next != 2 {
		t.Fatalf("first window = %d items, next %d", len(items), next)
	}
	items, next = Window(got, 2, 2)
	if len(items) != 1 || next != 0 {
		t.Fatalf("last window = %d items, next %d", len(items), next)
	}
	if items, next = Window(got, 9, 2); items == nil || len(items) != 0 || next != 0 {
		t.Fatalf("window past the end = %v, %d", items, next)
	}
}

func TestOrderCacheReusesTheLastFile(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/orders.gob"
	if err := ormo.DumpOrdersGobItems(path, []*ormo.InOutOrder{order("BTC", 1, 2, 0, false)}); err != nil {
		t.Fatal(err)
	}
	var cache OrderCache
	first, err := cache.Load(path)
	if err != nil || len(first) != 1 {
		t.Fatalf("load = %v, %v", first, err)
	}
	first[0] = nil // callers get a copy of the slice
	again, err := cache.Load(path)
	if err != nil || again[0] == nil {
		t.Fatalf("cache returned the caller's slice: %v, %v", again, err)
	}
}
