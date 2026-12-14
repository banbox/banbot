package metrics

import (
	"math"
	"testing"
	"time"

	"github.com/banbox/banbot/market/calendar"
)

func flatReturns(rows [][2]float64) []float64 {
	out := make([]float64, len(rows))
	for i, r := range rows {
		out[i] = r[1]
	}
	return out
}

// TestAnnualReturnAShare242: one full year of a 242 day market. The equity compounds on the 242 trading days, so
// the annualised return is the total return of the year; annualising the same run by calendar days (365 periods
// over the same 242 observations) would overstate it.
func TestAnnualReturnAShare242(t *testing.T) {
	cal := aShare242(t)
	var u DailyUlcer
	feedYear(&u, cal)
	u.Summary(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli(), time.Date(2024, 12, 31, 0, 0, 0, 0, time.UTC).UnixMilli(), []*calendar.Calendar{cal}, false)
	rets := flatReturns(u.ObservationReturns([]*calendar.Calendar{cal}))
	annual := AnnualFactor(time.Date(2024, 12, 31, 12, 0, 0, 0, time.UTC).UnixMilli(), cal)
	a := AnnualReturnOf(rets, annual)
	if a.Rate == nil || a.Reason != "" || a.Method != AnnualReturnMethod || a.AnnualDays != annual || a.Days != len(rets) {
		t.Fatalf("annual return = %+v", a)
	}
	total := 1.0
	for _, r := range rets {
		total *= 1 + r
	}
	want := math.Pow(total, annual/float64(len(rets))) - 1
	if math.Abs(*a.Rate-want) > 1e-12 {
		t.Fatalf("rate %v, want %v", *a.Rate, want)
	}
	// about a year of observations: the annualised return is about the total return (not total^(365/242))
	if math.Abs(*a.Rate-(total-1)) > 0.003 {
		t.Fatalf("rate %v of a one-year run with total return %v", *a.Rate, total-1)
	}
	if by365 := AnnualReturnOf(rets, 365); *by365.Rate <= *a.Rate*1.3 {
		t.Fatalf("365 periods over 242 observations must overstate: %v vs %v", *by365.Rate, *a.Rate)
	}
	if pct := a.Pct(); pct == nil || math.Abs(*pct-*a.Rate*100) > 1e-12 {
		t.Fatalf("pct %v", pct)
	}
}

// TestAnnualReturnCrypto365: a 24x7 run observes every UTC day and compounds over 365 periods a year.
func TestAnnualReturnCrypto365(t *testing.T) {
	var u DailyUlcer
	traded := feedYear(&u, nil)
	rets := flatReturns(u.ObservationReturns(nil))
	if traded != 366 || len(rets) != len(u.DailyEquity)-1 {
		t.Fatalf("%d moves, %d returns for %d closes", traded, len(rets), len(u.DailyEquity))
	}
	a := AnnualReturnOf(rets, AnnualFactor(0))
	total := 1.0
	for _, r := range rets {
		total *= 1 + r
	}
	if a.Rate == nil || a.AnnualDays != 365 || math.Abs(*a.Rate-(math.Pow(total, 365/float64(len(rets)))-1)) > 1e-12 {
		t.Fatalf("annual return = %+v (total %v over %d days)", a, total, len(rets))
	}
	// half of the year at the same pace annualises to the same rate
	half := AnnualReturnOf(rets[:182], 365)
	if half.Rate == nil || math.Abs(*half.Rate-*a.Rate) > 0.01 {
		t.Fatalf("half year %+v vs full year %v", half, *a.Rate)
	}
}

// TestAnnualReturnGivesNoMisleadingNumber: no value, with the reason, where the definition does not hold.
func TestAnnualReturnGivesNoMisleadingNumber(t *testing.T) {
	steady := func(n int, r float64) []float64 {
		out := make([]float64, n)
		for i := range out {
			out[i] = r
		}
		return out
	}
	wiped := steady(60, 0.001)
	wiped[40] = -1
	below := steady(60, 0.001)
	below[10] = -1.2
	cases := []struct {
		name    string
		returns []float64
		annual  float64
		reason  string
	}{
		{"no observation days", nil, 365, AnnualReasonNoObservations},
		{"shorter than the minimum", steady(MinAnnualReturnDays-1, 0.01), 365, AnnualReasonTooShort},
		{"equity reached zero", wiped, 365, AnnualReasonTotalLoss},
		{"loss above 100%", below, 242, AnnualReasonTotalLoss},
		{"total loss in a short run", []float64{0.1, -1}, 365, AnnualReasonTotalLoss},
		{"no annual days", steady(60, 0.001), 0, AnnualReasonNoAnnualDays},
		{"not finite", steady(40, 1e300), 365, AnnualReasonOverflow},
	}
	for _, c := range cases {
		a := AnnualReturnOf(c.returns, c.annual)
		if a.Rate != nil || a.Pct() != nil || a.Reason != c.reason || a.Days != len(c.returns) || a.Method != AnnualReturnMethod {
			t.Errorf("%s: %+v, want reason %q", c.name, a, c.reason)
		}
	}
	if a := AnnualReturnOf(steady(MinAnnualReturnDays, 0.001), 365); a.Rate == nil || a.Reason != "" {
		t.Errorf("exactly the minimum is reported: %+v", a)
	}
	// a loss short of 100% is a number
	if a := AnnualReturnOf(steady(100, -0.02), 365); a.Rate == nil || *a.Rate > -0.99 || *a.Rate <= -1 {
		t.Errorf("heavy loss: %+v", a)
	}
}
