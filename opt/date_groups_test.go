package opt

import (
	"fmt"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

func dateGroupOrders() []*ormo.InOutOrder {
	const hour = int64(3600_000)
	day0 := int64(1_700_006_400_000) // 2023-11-15 00:00 UTC
	var orders []*ormo.InOutOrder
	// every order opens at noon UTC and closes the next day (in the evening)
	for i := range 40 {
		enter := day0 + int64(i)*24*hour + 12*hour
		orders = append(orders, &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: int64(i + 1), Sid: 1, Symbol: "BTC/USDT", Timeframe: "1h",
			EnterAt: enter, ExitAt: enter + 30*hour, Profit: 1, Status: ormo.InOutStatusFullExit},
			Enter: &ormo.ExOrder{Price: 100, Average: 100, Filled: 1, Amount: 1}, Exit: &ormo.ExOrder{Price: 101, Average: 101, Filled: 1, Amount: 1}})
	}
	return orders
}

// The Date table groups a profit by the period it is realised in (the exit time); bt_legacy_date_groups and
// bt_compat: v0.9 keep the entry time of v0.9.x.
func TestDateGroupsUseTheExitTimeUnlessLegacy(t *testing.T) {
	previous := calcMeasureByOrdersFn
	t.Cleanup(func() { calcMeasureByOrdersFn = previous })
	calcMeasureByOrdersFn = func(orders []*ormo.InOutOrder, _ *ReportDeps) (float64, float64, *errs.Error) {
		return 1, 0.5, nil
	}
	titles := func(cfg *config.Config) []string {
		r := NewBTResult()
		r.reportDeps = replayReportDepsForTest(cfg)
		orders := dateGroupOrders()
		for _, od := range orders {
			r.reportDeps.Orders.AddHistoricalOrder(od)
		}
		r.groupByDates(orders)
		var out []string
		for _, g := range r.DateGrps {
			out = append(out, fmt.Sprintf("%s=%d", g.Title, g.OrderNum))
		}
		return out
	}
	exit := titles(nil)
	for name, cfg := range map[string]*config.Config{
		"switch": {BTLegacyDateGroups: true},
		"preset": {BTCompat: config.BtCompatV09},
	} {
		if got := titles(cfg); len(got) == 0 || strings.Join(got, ",") == strings.Join(exit, ",") {
			t.Fatalf("%s: legacy groups %v must differ from the exit-time groups %v", name, got, exit)
		}
	}
	// 16 orders open in November, but the one opened on the 30th closes on 1 December
	if want := []string{"2023-11=15", "2023-12=25"}; strings.Join(exit, ",") != strings.Join(want, ",") {
		t.Fatalf("exit-time groups = %v, want %v", exit, want)
	}
}

// Under bt_compat: v0.9 the Date table of the v0.9.7 order set is the one the v0.9.7 report wrote (rows, order
// counts and profit), whereas the default exit-time grouping moves orders across the quarter boundaries.
func TestLegacyDateGroupsReproduceTheV097Report(t *testing.T) {
	previous := calcMeasureByOrdersFn
	t.Cleanup(func() { calcMeasureByOrdersFn = previous })
	calcMeasureByOrdersFn = func(orders []*ormo.InOutOrder, _ *ReportDeps) (float64, float64, *errs.Error) { return 1, 0.5, nil }
	want, err := ParseBtResult("testdata/v0.9.7/detail.json")
	if err != nil {
		t.Fatal(err)
	}
	groups := func(cfg *config.Config) map[string]int {
		ods, err := ormo.LoadOrdersGob("../orm/ormo/testdata/v0.9.7/orders.gob")
		if err != nil {
			t.Fatal(err)
		}
		r := NewBTResult()
		r.reportDeps = replayReportDepsForTest(cfg)
		for _, od := range ods {
			r.reportDeps.Orders.AddHistoricalOrder(od)
		}
		r.groupByDates(ods)
		res := map[string]int{}
		for _, g := range r.DateGrps {
			res[g.Title] = g.OrderNum
		}
		return res
	}
	legacy, exit := groups(&config.Config{BTCompat: config.BtCompatV09}), groups(nil)
	if len(legacy) != len(want.DateGrps) {
		t.Fatalf("legacy rows = %d, v0.9.7 report has %d", len(legacy), len(want.DateGrps))
	}
	for _, g := range want.DateGrps {
		if legacy[g.Title] != g.OrderNum {
			t.Errorf("legacy %s = %d orders, v0.9.7 report has %d", g.Title, legacy[g.Title], g.OrderNum)
		}
	}
	if fmt.Sprint(legacy) == fmt.Sprint(exit) {
		t.Fatal("the default Date table must differ from the entry-time one on this order set")
	}
}
