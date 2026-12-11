package pricing

import (
	"math"
	"testing"
)

func TestParseDayCount(t *testing.T) {
	cases := map[string]DayCount{
		"ACT/ACT": ActActICMA, "act/act": ActActICMA, "Actual/Actual": ActActICMA, "ACT/ACT ICMA": ActActICMA,
		"act_act_icma": ActActICMA, "  ACT / ACT ": ActActICMA,
		"ACT/ACT ISDA": ActActISDA, "act/act isda": ActActISDA,
		"ACT/365": Act365F, "ACT/365F": Act365F, "ACT/365 FIXED": Act365F, "actual/365 fixed": Act365F, "ACT_365F": Act365F,
		"ACT/360": Act360, "Actual/360": Act360,
		"30/360": Thirty360US, "30/360 US": Thirty360US, "30U/360": Thirty360US, "30/360_us": Thirty360US,
		"30E/360": Thirty360E, "30/360 EURO": Thirty360E,
		"30/360 ISDA": Thirty360EISDA, "30E/360 ISDA": Thirty360EISDA,
	}
	for in, want := range cases {
		got, err := ParseDayCount(in)
		if err != nil || got != want {
			t.Errorf("ParseDayCount(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "ACT", "31/360", "ACT/ACT XYZ"} {
		if _, err := ParseDayCount(bad); err == nil {
			t.Errorf("ParseDayCount(%q) should fail", bad)
		}
	}
	// String round trips through ParseDayCount.
	for dc := ActActICMA; dc <= Thirty360EISDA; dc++ {
		got, err := ParseDayCount(dc.String())
		if err != nil || got != dc {
			t.Errorf("String/Parse round trip %v: %v %v", dc, got, err)
		}
	}
}

// Day counts follow the rule definitions in ISDA 2006 Definitions section 4.16
// and the 30/360 rules tabulated at
// https://en.wikipedia.org/wiki/Day_count_convention (30/360 US and 30E/360).
func TestDaysBetween(t *testing.T) {
	d := NewDate
	cases := []struct {
		name   string
		dc     DayCount
		a, b   Date
		want   int
		isRule string
	}{
		{"act leap year", Act365F, d(2024, 1, 1), d(2025, 1, 1), 366, ""},
		{"act 2000-02-29", Act360, d(2000, 2, 28), d(2000, 3, 1), 2, ""},
		// 30/360 US: last day of February rules.
		{"us feb29->mar31", Thirty360US, d(2024, 2, 29), d(2024, 3, 31), 30, "D1 Feb end ->30, then D2=31&D1>=30 ->30"},
		{"us feb28 (non-leap)->mar31", Thirty360US, d(2023, 2, 28), d(2023, 3, 31), 30, "D1 Feb end -> 30"},
		{"us feb28 leap is not month end", Thirty360US, d(2024, 2, 28), d(2024, 3, 31), 33, "D1=28 stays, D2=31 stays"},
		{"us both feb ends", Thirty360US, d(2023, 2, 28), d(2024, 2, 29), 360 + 0, "D1=30, D2=30"},
		{"us jan31->feb28", Thirty360US, d(2023, 1, 31), d(2023, 2, 28), 28, "D1=30; Feb end is D2 only"},
		{"us 31->31", Thirty360US, d(2024, 1, 31), d(2024, 3, 31), 60, "both -> 30"},
		{"us 15->31", Thirty360US, d(2024, 1, 15), d(2024, 3, 31), 76, "D2 stays 31"},
		{"us 30->31", Thirty360US, d(2024, 1, 30), d(2024, 3, 31), 60, "D2 -> 30"},
		{"us full year", Thirty360US, d(2024, 3, 15), d(2025, 3, 15), 360, ""},
		// 30E/360: both 31 -> 30.
		{"e 15->31", Thirty360E, d(2024, 1, 15), d(2024, 3, 31), 75, "D2 -> 30"},
		{"e feb29->mar31", Thirty360E, d(2024, 2, 29), d(2024, 3, 31), 31, "Feb end untouched"},
		{"e 31->31", Thirty360E, d(2024, 1, 31), d(2024, 3, 31), 60, ""},
		// 30E/360 ISDA: Feb end -> 30 on both dates.
		{"eisda feb29->mar31", Thirty360EISDA, d(2024, 2, 29), d(2024, 3, 31), 30, ""},
		{"eisda jan31->feb28 (non-leap)", Thirty360EISDA, d(2023, 1, 31), d(2023, 2, 28), 30, ""},
		{"eisda feb15->feb28 (non-leap)", Thirty360EISDA, d(2023, 2, 15), d(2023, 2, 28), 15, ""},
	}
	for _, c := range cases {
		if got := DaysBetween(c.dc, c.a, c.b); got != c.want {
			t.Errorf("%s: DaysBetween(%v, %v, %v) = %d, want %d (%s)", c.name, c.dc, c.a, c.b, got, c.want, c.isRule)
		}
	}
}

func TestYearFraction(t *testing.T) {
	d := NewDate
	near := func(name string, got, want float64) {
		t.Helper()
		if math.Abs(got-want) > 1e-14 {
			t.Errorf("%s: got %.16g want %.16g", name, got, want)
		}
	}
	a, b := d(2023, 7, 1), d(2024, 7, 1)
	// ISDA: 184 days of 2023 over 365 plus 182 days of 2024 over 366.
	near("isda split", YearFraction(ActActISDA, a, b, 0, 0, 0), 184.0/365+182.0/366)
	near("isda 2000 full year", YearFraction(ActActISDA, d(2000, 1, 1), d(2001, 1, 1), 0, 0, 0), 1)
	near("isda multi-year", YearFraction(ActActISDA, d(2022, 7, 1), d(2025, 1, 1), 0, 0, 0),
		184.0/365+2)
	near("isda negative", YearFraction(ActActISDA, b, a, 0, 0, 0), -(184.0/365 + 182.0/366))
	near("act365f", YearFraction(Act365F, d(2024, 1, 1), d(2025, 1, 1), 0, 0, 0), 366.0/365)
	near("act360", YearFraction(Act360, d(2024, 1, 1), d(2025, 1, 1), 0, 0, 0), 366.0/360)
	near("30/360 US", YearFraction(Thirty360US, d(2024, 2, 29), d(2025, 2, 28), 0, 0, 0), 1)
	// ICMA: a full coupon period is exactly 1/freq regardless of its length.
	for _, f := range []int{1, 2, 4, 12} {
		for _, p := range [][2]Date{{d(2024, 2, 29), d(2024, 8, 29)}, {d(2023, 9, 30), d(2024, 3, 31)}, {d(2024, 1, 15), d(2024, 2, 15)}} {
			near("icma full period", YearFraction(ActActICMA, p[0], p[1], p[0], p[1], f), 1/float64(f))
		}
	}
	// ICMA falls back to ISDA without a period.
	near("icma fallback", YearFraction(ActActICMA, a, b, 0, 0, 2), 184.0/365+182.0/366)
}
