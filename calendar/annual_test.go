package calendar

import (
	"math"
	"testing"
)

func TestDaysPerYear(t *testing.T) {
	cn := aShare(t)
	end := at(tzSH, "2024-12-20 15:00")
	if f, ok := DaysPerYear(end); !ok || f != 365 {
		t.Fatalf("no calendars: %v %v", f, ok)
	}
	if f, ok := DaysPerYear(end, FullDay); !ok || f != 365 {
		t.Fatalf("crypto: %v %v", f, ok)
	}
	f, ok := DaysPerYear(end, cn)
	if !ok || f < 238 || f > 248 {
		t.Fatalf("a-share factor %v %v", f, ok)
	}
	// a 24x7 member makes every date an observation
	if f, _ := DaysPerYear(end, cn, FullDay); f != 365 {
		t.Fatalf("mixed with 24x7: %v", f)
	}
	// outside the calendar's range nothing is known
	if f, ok := DaysPerYear(at(tzSH, "2010-06-01 10:00"), cn); ok || f != 365 {
		t.Fatalf("uncovered: %v %v", f, ok)
	}
	if math.IsNaN(f) {
		t.Fatal("nan")
	}
}

func TestDaysPerYearUSAndUnion(t *testing.T) {
	end := at(tzNY, "2024-12-31 12:00")
	fus, ok := DaysPerYear(end, us(t))
	if !ok || fus != 252 {
		t.Fatalf("us factor %v %v", fus, ok)
	}
	fcn, _ := DaysPerYear(end, aShare(t))
	both, _ := DaysPerYear(end, us(t), aShare(t))
	// the union observes every date either market trades: at least each member's days, at most 365
	if both < fus || both < fcn || both > 365 {
		t.Fatalf("union %v us %v cn %v", both, fus, fcn)
	}
	if both <= fus {
		t.Fatalf("a-share holidays that the US trades must add observations: %v %v", both, fus)
	}
}

func TestUnionTradingDay(t *testing.T) {
	cn := aShare(t)
	if UnionTradingDay(20240106, cn) { // Saturday
		t.Fatal("saturday is not a trading day")
	}
	if UnionTradingDay(20240209, cn) { // spring festival
		t.Fatal("holiday")
	}
	if !UnionTradingDay(20240109, cn) || !UnionTradingDay(20240106, cn, FullDay) || !UnionTradingDay(20240106) {
		t.Fatal("trading day / 24x7 union")
	}
}

func TestPeriodsPerYear(t *testing.T) {
	wall := func(intervalMS int64) float64 { return 365.25 * 86400000 / float64(intervalMS) }
	endCN, endUS := at(tzSH, "2024-12-20 15:00"), at(tzNY, "2024-12-31 12:00")
	cn, usCal := aShare(t), us(t)
	const hour, day = int64(3600000), int64(86400000)
	for _, tc := range []struct {
		name     string
		end, tf  int64
		cals     []*Calendar
		lo, hi   float64
		wantWall bool
	}{
		{"24x7 daily", endCN, day, []*Calendar{FullDay}, 0, 0, true},
		{"24x7 hourly", endCN, hour, []*Calendar{FullDay}, 0, 0, true},
		{"no calendar", endCN, 4 * hour, nil, 0, 0, true},
		{"24x7 member of a union", endCN, day, []*Calendar{cn, FullDay}, 0, 0, true},
		{"a-share daily is its trading days", endCN, day, []*Calendar{cn}, 238, 248, false},
		{"a-share 3d bars", endCN, 3 * day, []*Calendar{cn}, 238.0 / 3, 248.0 / 3, false},
		{"us daily", endUS, day, []*Calendar{usCal}, 252, 252, false},
		{"a-share weekly is calendar time", endCN, 7 * day, []*Calendar{cn}, 0, 0, true},
		// 4 trading hours per A-share day: about 243*4 hourly bars, far below the 8766 of a 24x7 market
		{"a-share hourly", endCN, hour, []*Calendar{cn}, 238 * 4, 248 * 4, false},
		{"us hourly", endUS, hour, []*Calendar{usCal}, 252 * 6, 252 * 7.5, false},
	} {
		got, ok := PeriodsPerYear(tc.end, tc.tf, tc.cals...)
		if !ok {
			t.Errorf("%s: not covered", tc.name)
			continue
		}
		if tc.wantWall {
			if got != wall(tc.tf) {
				t.Errorf("%s: %v, want the wall-clock %v", tc.name, got, wall(tc.tf))
			}
		} else if got < tc.lo || got > tc.hi {
			t.Errorf("%s: %v outside [%v, %v]", tc.name, got, tc.lo, tc.hi)
		}
	}
	// outside the calendar's range the factor is the wall-clock one and ok is false
	if got, ok := PeriodsPerYear(at(tzSH, "2010-06-01 10:00"), day, cn); ok || got != wall(day) {
		t.Errorf("uncovered: %v %v", got, ok)
	}
	if _, ok := PeriodsPerYear(endCN, 0, cn); ok {
		t.Error("a zero interval has no periods")
	}
}
