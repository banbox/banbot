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
