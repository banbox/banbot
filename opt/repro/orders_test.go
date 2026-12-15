package repro

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const ordersHeader = "sid,symbol,timeframe,direction,leverage,entAt,entTag,entPrice,entAmount,entCost,entFee,exitAt,exitTag,exitPrice,exitAmount,exitGot,exitFee,maxPftRate,maxDrawDown,profitRate,profit,strategy,funding\n"

func ordersCSV(rows ...string) string { return ordersHeader + strings.Join(rows, "\n") + "\n" }

const (
	orderA = "1,BTC/USDT:USDT,1h,long,1,2024-02-05 04:00:15,long,42709.50000000,0.00400000,170.8380,0.08541900,2024-02-05 16:24:41,trailing_stop,42475.61061821,0.00400000,169.9024,0.08495122,0.0165,-1.1059,-0.0065,-1.10592775,eqv:trail_stop,0.00000000"
	orderB = "2,ETH/USDT:USDT,1h,long,1,2024-02-05 04:00:15,long,2295.43000000,0.08700000,199.7024,0.09985120,2024-02-13 13:35:16,trailing_stop,2609.67645079,0.08700000,227.0419,0.11352093,0.1684,-0.7645,0.1358,27.12606909,eqv:trail_stop,0.00000000"
)

func compare(t *testing.T, oldCSV, newCSV string, explained []ExplainedDiff) *OrdersComparison {
	t.Helper()
	res, err := CompareOrders(strings.NewReader(oldCSV), strings.NewReader(newCSV), explained)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// The sid column differs between runs and is not part of the comparison; equal orders are equal.
func TestCompareOrdersEqualIgnoresSid(t *testing.T) {
	newB := strings.Replace(orderB, "2,ETH", "9,ETH", 1)
	res := compare(t, ordersCSV(orderA, orderB), ordersCSV(orderA, newB), nil)
	if !res.Equal || res.OldOrders != 2 || res.NewOrders != 2 || len(res.Mismatches) != 0 {
		t.Fatalf("%+v", res)
	}
}

func TestCompareOrdersFindsEveryKindOfDifference(t *testing.T) {
	cases := map[string]struct {
		mutate func(string) string
		field  string
	}{
		"exit time": {func(s string) string { return strings.Replace(s, "2024-02-05 16:24:41", "2024-02-05 16:24:42", 1) }, "exitAt"},
		"exit tag":  {func(s string) string { return strings.Replace(s, "trailing_stop", "sl", 1) }, "exitTag"},
		"entry px":  {func(s string) string { return strings.Replace(s, "42709.50000000", "42709.60000000", 1) }, "entPrice"},
		"exit px":   {func(s string) string { return strings.Replace(s, "42475.61061821", "42475.71061821", 1) }, "exitPrice"},
		"profit":    {func(s string) string { return strings.Replace(s, "-1.10592775", "-1.10692775", 1) }, "profit"},
		"amount":    {func(s string) string { return strings.Replace(s, "0.00400000,170", "0.00500000,170", 1) }, "entAmount"},
		"strategy":  {func(s string) string { return strings.Replace(s, "eqv:trail_stop", "eqv:other", 1) }, "strategy"},
		"timeframe": {func(s string) string { return strings.Replace(s, ",1h,", ",15m,", 1) }, "timeframe"},
	}
	for name, c := range cases {
		res := compare(t, ordersCSV(orderA), ordersCSV(c.mutate(orderA)), nil)
		if res.Equal || len(res.Mismatches) == 0 || res.Mismatches[0].Field != c.field {
			t.Fatalf("%s: want a %s mismatch, got %+v", name, c.field, res)
		}
	}
	// within tolerance: money 1e-6, price 1e-10 relative
	ok := strings.Replace(orderA, "-1.10592775", "-1.10592875", 1)
	if res := compare(t, ordersCSV(orderA), ordersCSV(ok), nil); !res.Equal {
		t.Fatalf("a 1e-6 money difference must be accepted: %+v", res.Mismatches)
	}
}

func TestCompareOrdersOnlyOldOnlyNewAndDuplicateKeys(t *testing.T) {
	res := compare(t, ordersCSV(orderA, orderB), ordersCSV(orderA), nil)
	if res.Equal || len(res.OnlyOld) != 1 || len(res.OnlyNew) != 0 {
		t.Fatalf("%+v", res)
	}
	// two orders with the same symbol, time, direction and tag stay distinct (numbered by file order)
	twin := strings.Replace(orderA, "-1.10592775", "-2.00000000", 1)
	res = compare(t, ordersCSV(orderA, twin), ordersCSV(orderA, twin), nil)
	if !res.Equal || res.OldOrders != 2 {
		t.Fatalf("%+v", res)
	}
}

func TestCompareOrdersExplainedAndUnused(t *testing.T) {
	changed := strings.Replace(orderA, "42709.50000000", "42709.60000000", 1)
	key := "BTC/USDT:USDT|2024-02-05 04:00:15|long|long#1"
	reason := "half-tick"
	res := compare(t, ordersCSV(orderA), ordersCSV(changed), []ExplainedDiff{{Key: key, Field: "entPrice", Reason: reason}})
	if !res.Equal || len(res.Explained) != 1 || res.Explained[0].Reason != reason || len(res.Unused) != 0 {
		t.Fatalf("an explained difference must not fail: %+v", res)
	}
	// a stale entry (nothing differs) is reported and fails, so the allowlist cannot rot
	res = compare(t, ordersCSV(orderA), ordersCSV(orderA), []ExplainedDiff{{Key: key, Field: "entPrice", Reason: reason}})
	if res.Equal || len(res.Unused) != 1 {
		t.Fatalf("an unused explanation must be reported: %+v", res)
	}
	// other fields of an explained order are still compared
	both := strings.Replace(changed, "-1.10592775", "-3.10592775", 1)
	res = compare(t, ordersCSV(orderA), ordersCSV(both), []ExplainedDiff{{Key: key, Field: "entPrice", Reason: reason}})
	if res.Equal || len(res.Mismatches) != 1 || res.Mismatches[0].Field != "profit" {
		t.Fatalf("%+v", res)
	}
}

func TestExplainedForFiltersByCase(t *testing.T) {
	list := []ExplainedDiff{{Key: "a"}, {Case: "x@real", Key: "b"}, {Case: "y@real", Key: "c"}}
	got := ExplainedFor(list, "x@real")
	if len(got) != 2 || got[0].Key != "a" || got[1].Key != "b" {
		t.Fatalf("%+v", got)
	}
}

func TestCompareOrderDirsChecksDetailFigures(t *testing.T) {
	write := func(dir, detail string) {
		if err := os.WriteFile(filepath.Join(dir, "orders.csv"), []byte(ordersCSV(orderA)), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "detail.json"), []byte(detail), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	oldDir, newDir := t.TempDir(), t.TempDir()
	write(oldDir, `{"totProfit":10.5,"maxDrawDownPct":1.2,"orderNum":1}`)
	write(newDir, `{"totProfit":10.5,"maxDrawDownPct":1.2004,"orderNum":1}`)
	res, err := CompareOrderDirs(oldDir, newDir, nil)
	if err != nil || !res.Equal || res.Detail == nil || !res.Detail.Equal {
		t.Fatalf("%v %+v", err, res)
	}
	write(newDir, `{"totProfit":10.5,"maxDrawDownPct":1.3,"orderNum":2}`)
	res, err = CompareOrderDirs(oldDir, newDir, nil)
	if err != nil || res.Equal || res.Detail.Equal || len(res.Mismatches) != 2 {
		t.Fatalf("%v %+v", err, res)
	}
	// a detail difference can be explained like an order difference
	res, _ = CompareOrderDirs(oldDir, newDir, []ExplainedDiff{{Key: "detail", Field: "maxDrawDownPct", Reason: "r"}, {Key: "detail", Field: "orderNum", Reason: "r"}})
	if !res.Equal || len(res.Explained) != 2 {
		t.Fatalf("%+v", res)
	}
}

func TestCompareOrderDirsTolWidensOnlyTheDrawdown(t *testing.T) {
	write := func(dir, detail string) {
		_ = os.WriteFile(filepath.Join(dir, "orders.csv"), []byte(ordersCSV(orderA)), 0o644)
		_ = os.WriteFile(filepath.Join(dir, "detail.json"), []byte(detail), 0o644)
	}
	oldDir, newDir := t.TempDir(), t.TempDir()
	write(oldDir, `{"totProfit":10,"maxDrawDownPct":0.0206,"orderNum":1}`)
	write(newDir, `{"totProfit":10,"maxDrawDownPct":0.0221,"orderNum":1}`)
	if res, _ := CompareOrderDirs(oldDir, newDir, nil); res.Equal {
		t.Fatalf("the default tolerance must reject 0.0015 pp: %+v", res)
	}
	if res, _ := CompareOrderDirsTol(oldDir, newDir, nil, 0.02); !res.Equal {
		t.Fatalf("a 0.02 pp tolerance must accept it: %+v", res)
	}
	write(newDir, `{"totProfit":11,"maxDrawDownPct":0.0221,"orderNum":1}`)
	if res, _ := CompareOrderDirsTol(oldDir, newDir, nil, 0.02); res.Equal {
		t.Fatalf("total profit stays strict: %+v", res)
	}
}
