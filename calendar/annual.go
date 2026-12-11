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
