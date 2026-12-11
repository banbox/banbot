package pricing

import (
	"fmt"
	"strings"
)

// DayCount identifies a day-count convention.
type DayCount uint8

const (
	// ActActICMA is "ACT/ACT" as used by bonds (ICMA / ISMA-99 Rule 251):
	// the year fraction is days / (freq * days in the coupon period), so a
	// full coupon period is exactly 1/freq. It needs the coupon period.
	ActActICMA DayCount = iota
	// ActActISDA splits the interval by calendar year and divides each part by
	// 365 or 366 (ISDA 2006 Definitions 4.16(b)). Excel basis 1 style.
	ActActISDA
	// Act365F is actual days / 365 (fixed).
	Act365F
	// Act360 is actual days / 360.
	Act360
	// Thirty360US is 30/360 US (NASD) bond basis, including the end-of-February
	// rules. Excel basis 0.
	Thirty360US
	// Thirty360E is 30E/360 (Eurobond basis): day 31 becomes 30 on both dates.
	Thirty360E
	// Thirty360EISDA is 30E/360 ISDA: any end-of-month day (including the
	// last day of February) becomes 30. The termination-date exception of the
	// ISDA text is not modelled, so the end-of-February rule applies to both dates.
	Thirty360EISDA
)

var dayCountNames = [...]string{
	ActActICMA:     "ACT/ACT ICMA",
	ActActISDA:     "ACT/ACT ISDA",
	Act365F:        "ACT/365F",
	Act360:         "ACT/360",
	Thirty360US:    "30/360 US",
	Thirty360E:     "30E/360",
	Thirty360EISDA: "30E/360 ISDA",
}

// String returns the canonical name accepted by ParseDayCount.
func (dc DayCount) String() string {
	if int(dc) < len(dayCountNames) {
		return dayCountNames[dc]
	}
	return fmt.Sprintf("DayCount(%d)", uint8(dc))
}

func (dc DayCount) valid() bool { return int(dc) < len(dayCountNames) }

func (dc DayCount) is30() bool {
	return dc == Thirty360US || dc == Thirty360E || dc == Thirty360EISDA
}

// ParseDayCount parses a day-count name. Matching is case-insensitive and
// tolerant of spaces, underscores, hyphens and "ACTUAL" for "ACT". Mapping:
//
//	ACT/ACT, ACTUAL/ACTUAL, ACT/ACT ICMA, ACT/ACT ISMA, ACT/ACT BOND -> ActActICMA
//	ACT/ACT ISDA, ACT/ACT HISTORICAL                                    -> ActActISDA
//	ACT/365, ACT/365F, ACT/365 FIXED, ACTUAL/365                       -> Act365F
//	ACT/360, ACTUAL/360                                                -> Act360
//	30/360, 30/360 US, 30/360 BOND, 30U/360, 30US/360, 30/360 NASD     -> Thirty360US
//	30E/360, 30/360 ICMA, 30/360 EURO, 30/360 EUROBOND                 -> Thirty360E
//	30E/360 ISDA, 30/360 ISDA, 30/360 GERMAN                           -> Thirty360EISDA
func ParseDayCount(s string) (DayCount, error) {
	k := strings.ToUpper(strings.TrimSpace(s))
	k = strings.NewReplacer("_", " ", "-", " ", "ACTUAL", "ACT").Replace(k)
	k = strings.Join(strings.Fields(strings.ReplaceAll(k, "/", " / ")), " ")
	k = strings.ReplaceAll(k, " / ", "/")
	if !strings.Contains(k, "/") { // "ACT 365F", "act_act_icma", "30 360 US"
		k = strings.Replace(k, " ", "/", 1)
	}
	switch k {
	case "ACT/ACT", "ACT/ACT ICMA", "ACT/ACT ISMA", "ACT/ACT BOND":
		return ActActICMA, nil
	case "ACT/ACT ISDA", "ACT/ACT HISTORICAL":
		return ActActISDA, nil
	case "ACT/365", "ACT/365F", "ACT/365 F", "ACT/365 FIXED":
		return Act365F, nil
	case "ACT/360":
		return Act360, nil
	case "30/360", "30/360 US", "30/360 BOND", "30/360 NASD", "30U/360", "30US/360":
		return Thirty360US, nil
	case "30E/360", "30/360 ICMA", "30/360 EURO", "30/360 EUROBOND", "30/360 E":
		return Thirty360E, nil
	case "30E/360 ISDA", "30/360 ISDA", "30/360 GERMAN":
		return Thirty360EISDA, nil
	}
	return 0, fmt.Errorf("pricing: unknown day count %q", s)
}

// DaysBetween returns the day-count numerator from d1 to d2: actual days for
// the ACT conventions, 30/360 days for the 30/360 family. It is negative when
// d2 is before d1 for the ACT conventions.
func DaysBetween(dc DayCount, d1, d2 Date) int {
	if !dc.is30() {
		return d2.Sub(d1)
	}
	y1, m1, dd1 := d1.YMD()
	y2, m2, dd2 := d2.YMD()
	switch dc {
	case Thirty360US:
		if d1.isFebEnd() && d2.isFebEnd() {
			dd2 = 30
		}
		if d1.isFebEnd() {
			dd1 = 30
		}
		if dd2 == 31 && dd1 >= 30 {
			dd2 = 30
		}
		if dd1 == 31 {
			dd1 = 30
		}
	case Thirty360E:
		dd1 = min(dd1, 30)
		dd2 = min(dd2, 30)
	case Thirty360EISDA:
		if d1.isMonthEnd() {
			dd1 = 30
		}
		if d2.isMonthEnd() {
			dd2 = 30
		}
	}
	return 360*(y2-y1) + 30*(int(m2)-int(m1)) + (dd2 - dd1)
}

// YearFraction returns the accrual year fraction from d1 to d2.
//
// periodStart and periodEnd are the bounds of the coupon period that contains
// [d1, d2] and freq is the number of coupons per year; they are only used by
// ActActICMA, where the result is days / (freq * days(periodStart, periodEnd)).
// ActActICMA with an invalid period (periodEnd <= periodStart) or freq <= 0
// falls back to ActActISDA. All other conventions ignore the period arguments.
// A negative result is returned when d2 is before d1.
func YearFraction(dc DayCount, d1, d2 Date, periodStart, periodEnd Date, freq int) float64 {
	switch dc {
	case ActActICMA:
		if freq > 0 && periodEnd > periodStart {
			return float64(d2.Sub(d1)) / (float64(freq) * float64(periodEnd.Sub(periodStart)))
		}
		return actActISDA(d1, d2)
	case ActActISDA:
		return actActISDA(d1, d2)
	case Act365F:
		return float64(d2.Sub(d1)) / 365
	case Act360:
		return float64(d2.Sub(d1)) / 360
	}
	return float64(DaysBetween(dc, d1, d2)) / 360
}

func actActISDA(d1, d2 Date) float64 {
	if d2 < d1 {
		return -actActISDA(d2, d1)
	}
	y1, _, _ := d1.YMD()
	y2, _, _ := d2.YMD()
	if y1 == y2 {
		return float64(d2.Sub(d1)) / float64(daysInYear(y1))
	}
	first := float64(NewDate(y1+1, 1, 1).Sub(d1)) / float64(daysInYear(y1))
	last := float64(d2.Sub(NewDate(y2, 1, 1))) / float64(daysInYear(y2))
	return first + float64(y2-y1-1) + last
}
