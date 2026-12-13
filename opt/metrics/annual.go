package metrics

import (
	"math"

	"github.com/banbox/banbot/market/calendar"
)

// AnnualFactor is the annualisation factor (observations per year) of the daily series of a portfolio that
// trades on the calendars cals, as of endMS. It is the single source of every Sharpe / Sortino
// annualisation in reports. Rule: the daily series is observed on the union of the trading days of all the
// markets involved, and the factor is the number of those dates per 365 days (calendar.DaysPerYear). A 24x7
// market (or no calendar) is 365 and any union containing one stays 365; a single market is its own trading
// days per year (about 252 for US equities, about 243 for A-shares). Where no calendar covers the last year
// the factor is 365.
func AnnualFactor(endMS int64, cals ...*calendar.Calendar) float64 {
	f, _ := calendar.DaysPerYear(endMS, cals...)
	return f
}

// FactorPeriods is the integer period count utils.SharpeRatioBy annualises with.
func FactorPeriods(factor float64) int {
	return max(1, int(math.Round(factor)))
}

// HasCalendarDays reports whether a calendar of cals is not 24x7, i.e. its trading days are not the UTC days.
func HasCalendarDays(cals []*calendar.Calendar) bool {
	for _, c := range cals {
		if c != nil && !c.Is24x7() {
			return true
		}
	}
	return false
}
