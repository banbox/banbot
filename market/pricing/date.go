// Package pricing holds bond and option analytics as pure functions.
//
// It depends only on the Go standard library. Dates are plain calendar dates
// (no time zone), times to expiry are in years, rates are decimals
// (0.05 = 5%). See doc/project/11_pricing.md for the conventions implemented.
package pricing

import (
	"fmt"
	"time"
)

// Date is a calendar date stored as days since 1970-01-01 in the proleptic
// Gregorian calendar. It carries no time of day and no time zone.
type Date int32

func isLeap(y int) bool { return y%4 == 0 && (y%100 != 0 || y%400 == 0) }

func daysInYear(y int) int {
	if isLeap(y) {
		return 366
	}
	return 365
}

func daysInMonth(y int, m time.Month) int {
	switch m {
	case time.February:
		if isLeap(y) {
			return 29
		}
		return 28
	case time.April, time.June, time.September, time.November:
		return 30
	}
	return 31
}

func floorDiv(a, b int) int {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// daysFromCivil converts a civil date to days since 1970-01-01
// (Howard Hinnant's algorithm). m must be in 1..12; d may be out of range and
// is then added as a day offset from the first of the month.
func daysFromCivil(y, m, d int) int {
	if m <= 2 {
		y--
	}
	era := floorDiv(y, 400)
	yoe := y - era*400
	mp := m + 9
	if m > 2 {
		mp = m - 3
	}
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}

// civilFromDays is the inverse of daysFromCivil.
func civilFromDays(z int) (int, time.Month, int) {
	z += 719468
	era := floorDiv(z, 146097)
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y := yoe + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d := doy - (153*mp+2)/5 + 1
	m := mp + 3
	if mp >= 10 {
		m = mp - 9
	}
	if m <= 2 {
		y++
	}
	return y, time.Month(m), d
}

// NewDate builds a Date. Out-of-range months and days are normalised the same
// way time.Date does (month 13 is January of the next year, day 0 is the last
// day of the previous month).
func NewDate(y int, m time.Month, d int) Date {
	mi := int(m) - 1
	y += floorDiv(mi, 12)
	mi -= floorDiv(mi, 12) * 12
	return Date(daysFromCivil(y, mi+1, 1) + d - 1)
}

// DateOf returns the calendar date of t in t's own location.
func DateOf(t time.Time) Date {
	y, m, d := t.Date()
	return NewDate(y, m, d)
}

// YMD returns the civil year, month and day.
func (d Date) YMD() (int, time.Month, int) { return civilFromDays(int(d)) }

// Time returns midnight UTC of the date.
func (d Date) Time() time.Time {
	y, m, dd := d.YMD()
	return time.Date(y, m, dd, 0, 0, 0, 0, time.UTC)
}

// AddDays returns d shifted by n days.
func (d Date) AddDays(n int) Date { return d + Date(n) }

// AddMonths shifts by n months and clamps the day to the end of the target
// month (Jan 31 + 1M = Feb 28/29).
func (d Date) AddMonths(n int) Date {
	y, m, day := d.YMD()
	t := y*12 + int(m) - 1 + n
	ny := floorDiv(t, 12)
	nm := time.Month(t-ny*12) + 1
	if dm := daysInMonth(ny, nm); day > dm {
		day = dm
	}
	return NewDate(ny, nm, day)
}

// Sub returns the number of days d - o.
func (d Date) Sub(o Date) int { return int(d) - int(o) }

// Before reports whether d is earlier than o.
func (d Date) Before(o Date) bool { return d < o }

// After reports whether d is later than o.
func (d Date) After(o Date) bool { return d > o }

// Weekday returns the day of the week.
func (d Date) Weekday() time.Weekday {
	return time.Weekday(((int(d)+4)%7 + 7) % 7)
}

// String formats the date as ISO 8601 (YYYY-MM-DD).
func (d Date) String() string {
	y, m, dd := d.YMD()
	return fmt.Sprintf("%04d-%02d-%02d", y, int(m), dd)
}

// isMonthEnd reports whether d is the last day of its month.
func (d Date) isMonthEnd() bool {
	y, m, dd := d.YMD()
	return dd == daysInMonth(y, m)
}

// isFebEnd reports whether d is the last day of February.
func (d Date) isFebEnd() bool {
	_, m, _ := d.YMD()
	return m == time.February && d.isMonthEnd()
}
