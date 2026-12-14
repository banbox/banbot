package metrics

import (
	"math"
	"testing"
	"time"

	"github.com/banbox/banbot/market/calendar"
)

// aShare242 is a weekday calendar of 2024 with 20 weekday holidays: 242 trading days, the size of the A-share market.
func aShare242(t *testing.T) *calendar.Calendar {
	t.Helper()
	holidays := []int32{20240101, 20240212, 20240213, 20240214, 20240215, 20240216, 20240404, 20240405, 20240501, 20240502,
		20240503, 20240610, 20240916, 20240917, 20241001, 20241002, 20241003, 20241004, 20241007, 20241008}
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: "Asia/Shanghai", From: 20240101, To: 20241231,
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 690}, {Kind: calendar.KindRegular, Start: 780, End: 900}},
		Holidays: holidays}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return cal
}

// feedYear records one close per UTC day of 2024 (the equity moves on trading days only) and returns the number of
// trading days with a move.
func feedYear(u *DailyUlcer, cal *calendar.Calendar) (traded int) {
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	equity := 100000.0
	u.Record(start.UnixMilli(), equity, start.UnixMilli(), equity)
	for d := 0; d < 366; d++ {
		day := start.AddDate(0, 0, d)
		date := int32(day.Year()*10000 + int(day.Month())*100 + day.Day())
		if cal == nil || calendar.UnionTradingDay(date, cal) {
			equity *= 1 + 0.001*float64(1-2*(d%2)) + 0.0004
			traded++
		}
		u.Record(day.Add(23*time.Hour).UnixMilli(), equity, start.UnixMilli(), 100000)
	}
	return traded
}

func TestObservationReturnsOnTradingDaysOnly(t *testing.T) {
	cal := aShare242(t)
	var u DailyUlcer
	traded := feedYear(&u, cal)
	if traded != 242 {
		t.Fatalf("fixture has %d trading days, want 242", traded)
	}
	// the open day is closed by Summary like the report does
	u.Summary(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli(), time.Date(2024, 12, 31, 0, 0, 0, 0, time.UTC).UnixMilli(), []*calendar.Calendar{cal}, false)
	rets := u.ObservationReturns([]*calendar.Calendar{cal})
	if len(rets) < 240 || len(rets) > 243 {
		t.Fatalf("%d observation returns for a 242 day market", len(rets))
	}
	zero := 0
	for _, r := range rets {
		if r[1] == 0 {
			zero++
		}
	}
	if zero > 2 {
		t.Fatalf("%d zero returns: the repeated closes of weekends and holidays are not observations", zero)
	}
	if all := u.ObservationReturns(nil); len(all) != len(u.DailyEquity)-1 {
		t.Fatalf("a 24x7 portfolio observes every day: %d vs %d rows", len(all), len(u.DailyEquity))
	}
	if r := (&DailyUlcer{}).ObservationReturns(nil); r == nil || len(r) != 0 {
		t.Fatalf("empty recorder: %v", r)
	}
}

// TestMeasuresByReturnsUsesAnnualDays: Sharpe of the same daily returns scales with sqrt(annualDays); with the
// 365 of a 24x7 market the ratio of a 242 day market is overstated by sqrt(365/242).
func TestMeasuresByReturnsUsesAnnualDays(t *testing.T) {
	cal := aShare242(t)
	var u DailyUlcer
	feedYear(&u, cal)
	rets := u.ObservationReturns([]*calendar.Calendar{cal})
	flat := make([]float64, len(rets))
	for i, r := range rets {
		flat[i] = r[1]
	}
	end := time.Date(2024, 12, 31, 12, 0, 0, 0, time.UTC).UnixMilli()
	annual := AnnualFactor(end, cal)
	if annual < 238 || annual > 246 {
		t.Fatalf("annualDays = %v for a 242 day calendar", annual)
	}
	m242, err := MeasuresByReturns(flat, annual)
	s242, so242 := m242.Sharpe, m242.Sortino
	if err != nil || s242 <= 0 || so242 <= 0 && !math.IsInf(so242, 1) {
		t.Fatalf("sharpe %v sortino %v err %v", s242, so242, err)
	}
	m365, _ := MeasuresByReturns(flat, 365)
	s365 := m365.Sharpe
	want := math.Sqrt(float64(FactorPeriods(annual)) / 365)
	if got := s242 / s365; math.Abs(got-want) > 1e-9 {
		t.Fatalf("sharpe ratio %v, want sqrt(%d/365) = %v", got, FactorPeriods(annual), want)
	}
	if m, err := MeasuresByReturns(nil, annual); m.Sharpe != 0 || m.Sortino != 0 || err != nil ||
		m.AnnualReturn.Rate != nil || m.AnnualReturn.Reason != AnnualReasonNoObservations {
		t.Fatalf("empty returns: %+v %v", m, err)
	}
	// the annualised return of the same call is on the same convention
	if a := m242.AnnualReturn; a.Rate == nil || a.AnnualDays != annual || a.Days != len(flat) || a.Method != AnnualReturnMethod {
		t.Fatalf("annual return of the 242 day run: %+v", a)
	}
}
