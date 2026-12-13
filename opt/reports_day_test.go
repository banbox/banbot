package opt

import (
	"math"
	"slices"
	"testing"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/stats"
)

func reportAShare(t testing.TB) *calendar.Calendar {
	t.Helper()
	c, err := calendar.NewFromTemplates(calendar.TemplateSpec{
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 690}, {Kind: calendar.KindRegular, Start: 780, End: 900}},
		TZ:       "Asia/Shanghai", From: 20240101, To: 20241231,
		Holidays: []int32{20240101, 20240209, 20240212, 20240213, 20240214, 20240215, 20240216, 20240404, 20240405, 20240501,
			20240502, 20240503, 20240610, 20240916, 20240917, 20241001, 20241002, 20241003, 20241004, 20241007},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func reportUS(t testing.TB) *calendar.Calendar {
	t.Helper()
	c, err := calendar.NewFromTemplates(calendar.TemplateSpec{
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 960}},
		TZ:       "America/New_York", From: 20240101, To: 20241231,
		Holidays: []int32{20240101, 20240115, 20240219, 20240329, 20240527, 20240619, 20240704, 20240902, 20241128, 20241225},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestAnnualFactorByMarket(t *testing.T) {
	end := int64(1735603200000) // 2024-12-31
	if f := metrics.AnnualFactor(end, calendar.FullDay); f != 365 {
		t.Fatalf("crypto must stay 365, got %v", f)
	}
	if f := metrics.AnnualFactor(end); f != 365 {
		t.Fatalf("no calendar = 365, got %v", f)
	}
	us := metrics.AnnualFactor(end, reportUS(t))
	cn := metrics.AnnualFactor(end, reportAShare(t))
	if us != 252 {
		t.Fatalf("US trading days per year = %v", us)
	}
	if cn < 238 || cn > 246 {
		t.Fatalf("A-share trading days per year = %v", cn)
	}
	mixed := metrics.AnnualFactor(end, reportUS(t), reportAShare(t))
	if mixed <= max(us, cn) || mixed > 365 {
		t.Fatalf("union of US and A-share dates must exceed both: %v (us %v, cn %v)", mixed, us, cn)
	}
	if f := metrics.AnnualFactor(end, reportUS(t), calendar.FullDay); f != 365 {
		t.Fatalf("a 24x7 member keeps 365: %v", f)
	}
}

func TestMeasuresByOrderCurveUsesFactor(t *testing.T) {
	curve := []float64{100, 101, 100, 103, 104, 102, 106}
	s365, _, err := metrics.MeasuresByCurve(curve, 365)
	if err != nil {
		t.Fatal(err)
	}
	s252, _, err := metrics.MeasuresByCurve(curve, 252)
	if err != nil {
		t.Fatal(err)
	}
	if s365 == 0 || math.Abs(s252/s365-math.Sqrt(252.0/365)) > 1e-9 {
		t.Fatalf("sharpe must annualise with sqrt(factor): 365=%v 252=%v", s365, s252)
	}
}

func TestCalcMeasuresByRealFactor(t *testing.T) {
	real := make([]float64, 0, 253)
	v := 100.0
	for i := 0; i < 253; i++ {
		v *= 1 + 0.001*float64(1+i%3-1)
		real = append(real, v)
	}
	rangeSecs := int64(365 * 86400)
	a, _, err := metrics.CalcMeasuresByReal(real, rangeSecs, "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	b, _, err := metrics.CalcMeasuresByReal(real, rangeSecs, "1d", 365, 0)
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatalf("empty tf is 1d/365: %v vs %v", a, b)
	}
}

func TestCalendarUlcerUsesTradingDays(t *testing.T) {
	const start = int64(1706832000000) // 2024-02-02 00:00 UTC, a Friday
	mk := func(cals ...*calendar.Calendar) *BTResult {
		r := NewBTResult()
		r.obsCals = cals
		r.DailyEquity = [][2]float64{
			{float64(start), 100}, {float64(start + dayMS), 100}, {float64(start + 2*dayMS), 100}, {float64(start + 3*dayMS), 100},
		}
		r.SetOpenDay(start/dayMS+3, 90) // Monday is open
		return r
	}
	cn := mk(reportAShare(t)).calendarUlcer()
	all := mk(calendar.FullDay).calendarUlcer()
	if cn.Count() != 3 || all.Count() != 5 {
		t.Fatalf("observations: a-share %d (Fri close + baseline + Monday), 24x7 %d", cn.Count(), all.Count())
	}
	ui, _, _ := cn.Performance(1, 0)
	uiAll, _, _ := all.Performance(1, 0)
	// the same drawdown spread over fewer observations is deeper: weekends no longer dilute it
	if ui == nil || uiAll == nil || *ui <= *uiAll {
		t.Fatalf("ulcer a-share %v must exceed 24x7 %v", ui, uiAll)
	}
	want, _, _ := stats.CalcUlcerPerformance([]float64{100, 100, 90}, 1, 0)
	if math.Abs(*ui-*want) > 1e-12 {
		t.Fatalf("ulcer %v want %v", *ui, *want)
	}
}

func TestFillDayCloses(t *testing.T) {
	got := fillDayCloses(map[int32]float64{20240205: 11, 20240207: 13}, []int32{20240202, 20240203, 20240205, 20240206, 20240207})
	if !slices.Equal(got, []float64{11, 11, 11, 11, 13}) {
		t.Fatalf("closes %v", got)
	}
}

func TestGroupItemsBaseCurrencyAndFXFlag(t *testing.T) {
	mkOd := func(profit float64, cur string) *ormo.InOutOrder {
		od := &ormo.InOutOrder{
			IOrder: &ormo.IOrder{Symbol: "X", Profit: profit, Leverage: 1, EnterAt: 1000, ExitAt: 2000},
			Enter:  &ormo.ExOrder{Filled: 1, Average: 10},
			Exit:   &ormo.ExOrder{Filled: 1, Average: 10},
		}
		od.SetLedger(&ormo.OrderLedger{Currency: cur})
		return od
	}
	conv := &ormo.BaseConv{Base: "USD", Rate: func(from, to string, _ int64) (float64, bool) {
		if from == "CNY" {
			return 0.1, true
		}
		return 0, false
	}}
	usd, cny, hkd := mkOd(5, "USD"), mkOd(20, "CNY"), mkOd(7, "HKD")
	if r, ok := orderBaseRate(conv, cny); !ok || r != 0.1 {
		t.Fatalf("cny rate %v %v", r, ok)
	}
	if r, ok := orderBaseRate(conv, usd); !ok || r != 1 {
		t.Fatalf("usd rate %v %v", r, ok)
	}
	if _, ok := orderBaseRate(conv, hkd); ok {
		t.Fatal("hkd has no rate and must be unavailable")
	}
	if m := addMissing(nil, "HKD", "HKD", "EUR"); !slices.Equal(m, []string{"EUR", "HKD"}) {
		t.Fatalf("missing set %v", m)
	}
	// groups: no runtime, the first order's currency is the base; a foreign currency without a rate is flagged
	groups, err := groupItemsWithDeps([]*ormo.InOutOrder{usd, cny, usd}, false, func(*ormo.InOutOrder, int) string { return "all" }, nil)
	if err != nil || len(groups) != 1 {
		t.Fatalf("groups %v %v", groups, err)
	}
	g := groups[0]
	if g.ProfitSum != 10 || !slices.Equal(g.FXUnavailable, []string{"CNY"}) || g.OrderNum != 3 {
		t.Fatalf("group %+v", g.RowPart)
	}
}
