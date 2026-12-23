package opt

import (
	"fmt"
	"strings"
	"testing"
	"time"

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

// Month rows are built from each order's own time, so a weekly or quarterly Date table cannot shift an order into the
// month its week or quarter starts in.
func TestMonthGroupsBucketEachOrderByItsExitTime(t *testing.T) {
	at := func(y int, m time.Month, d, h int) int64 { return time.Date(y, m, d, h, 0, 0, 0, time.UTC).UnixMilli() }
	var orders []*ormo.InOutOrder
	add := func(enter, exit int64) {
		orders = append(orders, &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: int64(len(orders) + 1), Sid: 1, Symbol: "BTC/USDT", Timeframe: "1h",
			EnterAt: enter, ExitAt: exit, Profit: 1, Status: ormo.InOutStatusFullExit},
			Enter: &ormo.ExOrder{Price: 100, Average: 100, Filled: 1, Amount: 1}, Exit: &ormo.ExOrder{Price: 101, Average: 101, Filled: 1, Amount: 1}})
	}
	// ISO week 2026-W36 starts on Monday 31 August; ISO week 2026-W53 runs into January 2027
	add(at(2026, 9, 1, 0), at(2026, 9, 1, 1))
	add(at(2026, 8, 31, 22), at(2026, 8, 31, 23))
	add(at(2026, 9, 30, 20), at(2026, 10, 1, 0))
	add(at(2026, 12, 31, 20), at(2026, 12, 31, 23))
	add(at(2026, 12, 31, 20), at(2027, 1, 1, 0))
	for range 40 { // enough orders over a few months to make the Date table weekly
		add(at(2026, 10, 10, 0), at(2026, 10, 10, 1))
	}
	r := NewBTResult()
	r.reportDeps = replayReportDepsForTest(nil)
	for _, od := range orders {
		r.reportDeps.Orders.AddHistoricalOrder(od)
	}
	r.groupByDates(orders)
	var got []string
	for _, g := range r.MonthGrps {
		got = append(got, fmt.Sprintf("%s=%d", g.Title, g.OrderNum))
	}
	want := []string{"2026-08=1", "2026-09=1", "2026-10=41", "2026-12=1", "2027-01=1"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("months = %v, want %v", got, want)
	}
}

// A quarterly Date table follows calendar quarters.
func TestDateGroupQuartersAreCalendarQuarters(t *testing.T) {
	previous := calcMeasureByOrdersFn
	t.Cleanup(func() { calcMeasureByOrdersFn = previous })
	at := func(y int, m time.Month, d int) int64 { return time.Date(y, m, d, 12, 0, 0, 0, time.UTC).UnixMilli() }
	var orders []*ormo.InOutOrder
	for i := range 800 { // about 40 orders in each of 20 quarters
		exit := at(2021, 1, 1) + int64(i)*(at(2025, 12, 31)-at(2021, 1, 1))/799
		orders = append(orders, &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: int64(i + 1), Sid: 1, Symbol: "BTC/USDT", Timeframe: "1h",
			EnterAt: exit - 3600_000, ExitAt: exit, Profit: 1, Status: ormo.InOutStatusFullExit},
			Enter: &ormo.ExOrder{Price: 100, Average: 100, Filled: 1, Amount: 1}, Exit: &ormo.ExOrder{Price: 101, Average: 101, Filled: 1, Amount: 1}})
	}
	r := NewBTResult()
	r.reportDeps = replayReportDepsForTest(nil)
	for _, od := range orders {
		r.reportDeps.Orders.AddHistoricalOrder(od)
	}
	r.groupByDates(orders)
	if len(r.DateGrps) != 20 {
		t.Fatalf("%d groups, first %q", len(r.DateGrps), r.DateGrps[0].Title)
	}
	for i, g := range r.DateGrps {
		if want := fmt.Sprintf("%04d-%02d", 2021+i/4, i%4*3+1); g.Title != want {
			t.Fatalf("group %d = %q, want %q", i, g.Title, want)
		}
	}
}
