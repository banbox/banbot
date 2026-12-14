package pricing

import (
	"testing"
	"time"
)

func TestDateRoundTrip(t *testing.T) {
	// Date <-> time.Time must agree over a wide range, including leap years.
	start := time.Date(1899, 12, 25, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 366*260; i += 7 {
		tm := start.AddDate(0, 0, i)
		d := DateOf(tm)
		if !d.Time().Equal(tm) {
			t.Fatalf("round trip %v -> %v", tm, d.Time())
		}
		y, m, dd := d.YMD()
		if y != tm.Year() || m != tm.Month() || dd != tm.Day() {
			t.Fatalf("YMD(%v) = %d-%d-%d", tm, y, m, dd)
		}
		if d.Weekday() != tm.Weekday() {
			t.Fatalf("weekday(%v) = %v want %v", tm, d.Weekday(), tm.Weekday())
		}
	}
	if NewDate(1970, 1, 1) != 0 || NewDate(1970, 1, 2) != 1 || NewDate(1969, 12, 31) != -1 {
		t.Fatal("epoch anchors wrong")
	}
}

func TestDateOfUsesOwnLocation(t *testing.T) {
	loc := time.FixedZone("x", 8*3600)
	tm := time.Date(2024, 3, 1, 1, 0, 0, 0, loc) // 2024-02-29 17:00 UTC
	if got := DateOf(tm); got != NewDate(2024, 3, 1) {
		t.Fatalf("DateOf = %v", got)
	}
}

func TestDateNormalise(t *testing.T) {
	if got := NewDate(2024, 13, 1); got != NewDate(2025, 1, 1) {
		t.Fatalf("month 13 -> %v", got)
	}
	if got := NewDate(2024, 3, 0); got != NewDate(2024, 2, 29) {
		t.Fatalf("day 0 -> %v", got)
	}
	if got := NewDate(2024, 0, 15); got != NewDate(2023, 12, 15) {
		t.Fatalf("month 0 -> %v", got)
	}
}

func TestAddMonths(t *testing.T) {
	cases := []struct {
		in   Date
		n    int
		want Date
	}{
		{NewDate(2023, 1, 31), 1, NewDate(2023, 2, 28)},
		{NewDate(2024, 1, 31), 1, NewDate(2024, 2, 29)},
		{NewDate(2024, 3, 31), -1, NewDate(2024, 2, 29)},
		{NewDate(2024, 8, 31), 6, NewDate(2025, 2, 28)},
		{NewDate(2024, 8, 31), -6, NewDate(2024, 2, 29)},
		{NewDate(2024, 1, 15), -13, NewDate(2022, 12, 15)},
		{NewDate(2024, 11, 30), 3, NewDate(2025, 2, 28)},
		{NewDate(2024, 5, 31), 12, NewDate(2025, 5, 31)},
	}
	for _, c := range cases {
		if got := c.in.AddMonths(c.n); got != c.want {
			t.Errorf("%v + %dM = %v, want %v", c.in, c.n, got, c.want)
		}
	}
}

func TestDateMisc(t *testing.T) {
	d := NewDate(2024, 2, 29)
	if d.String() != "2024-02-29" {
		t.Fatal(d.String())
	}
	if d.AddDays(1) != NewDate(2024, 3, 1) || d.AddDays(-60) != NewDate(2023, 12, 31) {
		t.Fatal("AddDays")
	}
	if NewDate(2025, 1, 1).Sub(NewDate(2024, 1, 1)) != 366 {
		t.Fatal("Sub")
	}
	if !d.Before(d.AddDays(1)) || !d.AddDays(1).After(d) || d.After(d) {
		t.Fatal("Before/After")
	}
}
