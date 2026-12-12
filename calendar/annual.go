package calendar

import "time"

// AnnualWindowDays is the length of the window DaysPerYear observes.
const AnnualWindowDays = 365

// DaysPerYear is the annualisation factor of a daily series on the union of the trading days of cals: the
// number of dates that are a trading day of at least one calendar, observed over the AnnualWindowDays dates
// ending at the UTC date of endMS, scaled to a 365 day year. Dates outside the Range of every calendar are
// unknown and leave the window. A nil calendar and FullDay trade every date, so a union containing one is 365
// and a single 24x7 market stays exactly 365. A single market reduces to its own trading days per year (about
// 252 for US equities, about 243 for A-shares). ok is false when no date of the window is covered; the
// returned factor is then 365.
func DaysPerYear(endMS int64, cals ...*Calendar) (factor float64, ok bool) {
	if len(cals) == 0 {
		return AnnualWindowDays, true
	}
	for _, c := range cals {
		if c == nil || c.Is24x7() {
			return AnnualWindowDays, true
		}
	}
	end := time.UnixMilli(endMS).UTC()
	end = time.Date(end.Year(), end.Month(), end.Day(), 0, 0, 0, 0, time.UTC)
	covered, traded := 0, 0
	for i := 0; i < AnnualWindowDays; i++ {
		d := end.AddDate(0, 0, -i)
		date := int32(d.Year()*10000 + int(d.Month())*100 + d.Day())
		mid := d.UnixMilli()
		var isCovered, isTrade bool
		for _, c := range cals {
			if c.Covers(mid) {
				isCovered = true
				if _, yes := c.Day(date); yes {
					isTrade = true
					break
				}
			}
		}
		if isCovered {
			covered++
			if isTrade {
				traded++
			}
		}
	}
	if covered == 0 {
		return AnnualWindowDays, false
	}
	return float64(traded*AnnualWindowDays) / float64(covered), true
}

// UnionTradingDay reports whether date is a trading day of at least one calendar of cals (a nil calendar and
// FullDay trade every date). It is the membership test of the daily observation series of a portfolio.
func UnionTradingDay(date int32, cals ...*Calendar) bool {
	if len(cals) == 0 {
		return true
	}
	for _, c := range cals {
		if c == nil {
			return true
		}
		if _, yes := c.Day(date); yes {
			return true
		}
	}
	return false
}

// wallClockYearMS is the Julian year: the periods-per-year basis of a series that runs around the clock.
const wallClockYearMS = 365.25 * 86400000

// PeriodsPerYear is the number of bars of intervalMS the instruments of cals produce in a year, the
// annualisation factor of a bar-return series. A nil calendar and FullDay run around the clock, so a union
// containing one (or no calendar) is the wall-clock count 365.25 days / interval. Otherwise, an interval of whole
// days below a week counts the trading days of the union (DaysPerYear) at that many days per bar, a longer
// interval is calendar-time (weeks and months are natural periods), and an intraday interval counts the bars
// the most active calendar forms over the AnnualWindowDays dates before endMS (ExpectedBars). ok is false when
// a calendar does not cover the window; the wall-clock figure is then returned.
func PeriodsPerYear(endMS, intervalMS int64, cals ...*Calendar) (periods float64, ok bool) {
	if intervalMS <= 0 {
		return 0, false
	}
	wall := wallClockYearMS / float64(intervalMS)
	if len(cals) == 0 {
		return wall, true
	}
	for _, c := range cals {
		if c == nil || c.Is24x7() {
			return wall, true
		}
	}
	const dayMS = 86400000
	switch {
	case intervalMS%dayMS == 0 && intervalMS < 7*dayMS:
		days, covered := DaysPerYear(endMS, cals...)
		if !covered {
			return wall, false
		}
		return days * dayMS / float64(intervalMS), true
	case intervalMS >= dayMS:
		return wall, true
	}
	if intervalMS%1000 != 0 {
		return wall, false
	}
	// intraday: trading days per year of the union times the bars of a trading day of the most active
	// calendar, measured on the part of the window the calendar covers
	days, covered := DaysPerYear(endMS, cals...)
	if !covered {
		return wall, false
	}
	end := time.UnixMilli(endMS).UTC()
	end = time.Date(end.Year(), end.Month(), end.Day(), 0, 0, 0, 0, time.UTC)
	winStart, winEnd := end.AddDate(0, 0, -AnnualWindowDays).UnixMilli(), end.UnixMilli()
	perDay := 0.0
	for _, c := range cals {
		rs, re := c.Range()
		from, to := max(winStart, rs), min(winEnd, re)
		bars, ok1 := c.ExpectedBars(int(intervalMS/1000), from, to)
		tradingDays, ok2 := c.ExpectedBars(86400, from, to)
		if !ok1 || !ok2 || tradingDays <= 0 {
			continue
		}
		perDay = max(perDay, float64(bars)/float64(tradingDays))
	}
	if perDay <= 0 {
		return wall, false
	}
	return days * perDay, true
}
