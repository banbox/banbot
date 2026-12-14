package metrics

import (
	"time"

	"github.com/banbox/banbot/market/calendar"
)

// ObservationReturns are the simple returns between consecutive observation-day closes of DailyEquity, the
// detail.json "dailyReturns" field: rows of [UTC day end ms, return]. The observation days are the ones
// AnnualFactor counts: with a session calendar among cals only the UTC dates that are a trading day of at least
// one calendar (a weekend or holiday repeats the previous close and is no observation), otherwise every UTC day.
// The starting equity (the first row) is the baseline and has no return. A previous close <= 0 gives 0. The list
// is never nil. Annualise it with the report's annualDays (MeasuresByReturns).
func (u *DailyUlcer) ObservationReturns(cals []*calendar.Calendar) [][2]float64 {
	out := [][2]float64{}
	filter := HasCalendarDays(cals)
	prev, havePrev := 0.0, false
	for i, row := range u.DailyEquity {
		if i > 0 && filter && !calendar.UnionTradingDay(utcDate(int64(row[0])-1), cals...) {
			continue
		}
		if havePrev {
			ret := 0.0
			if prev > 0 {
				ret = row[1]/prev - 1
			}
			out = append(out, [2]float64{row[0], ret})
		}
		prev, havePrev = row[1], true
	}
	return out
}

func utcDate(ms int64) int32 {
	t := time.UnixMilli(ms).UTC()
	return int32(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

// ReturnMeasures are the annualised measures of a series of observation-day returns, all on one convention:
// annualDays observation days per year.
type ReturnMeasures struct {
	Sharpe, Sortino float64
	AnnualReturn    AnnualReturn
}

// MeasuresByReturns annualises daily returns with annualDays observations per year, the annualDays of the report
// (AnnualFactor of the calendars of the traded markets: 365 for 24x7 markets, about 242 for A-shares): Sharpe /
// Sortino with a risk-free rate of 0, and the annualised return by AnnualReturnOf. Use it for a portfolio that is
// composed from several reports: take the annualDays of the composite's own calendars, not 365.
func MeasuresByReturns(returns []float64, annualDays float64) (ReturnMeasures, error) {
	out := ReturnMeasures{AnnualReturn: AnnualReturnOf(returns, annualDays)}
	if len(returns) == 0 {
		return out, nil
	}
	sharpe, sortino, e := CalcMeasures(returns, FactorPeriods(annualDays), 0)
	if e != nil {
		return out, e
	}
	out.Sharpe, out.Sortino = sharpe, sortino
	return out, nil
}
