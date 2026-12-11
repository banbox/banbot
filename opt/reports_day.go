package opt

import (
	"math"
	"slices"
	"sort"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

const dayMS = int64(86400000)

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

// factorPeriods is the integer period count utils.SharpeRatioBy annualises with.
func factorPeriods(factor float64) int {
	return max(1, int(math.Round(factor)))
}

// hasCalendarDays reports whether a calendar of cals is not 24x7, i.e. its trading days are not the UTC days.
func hasCalendarDays(cals []*calendar.Calendar) bool {
	for _, c := range cals {
		if c != nil && !c.Is24x7() {
			return true
		}
	}
	return false
}

// instrumentOf is the instrument an order trades: the catalog's instrument of its sid, else the one the
// symbol resolves to.
func (d *ReportDeps) instrumentOf(od *ormo.InOutOrder) *orm.Instrument {
	if d == nil || d.Symbols == nil || od == nil {
		return nil
	}
	ins := d.Symbols.BySID(int32(od.Sid))
	if ins == nil || ins.Symbol != od.Symbol {
		ins, _ = d.Symbols.Resolve(od.Symbol)
	}
	return ins
}

// orderCalendars lists the distinct calendars of the instruments the orders trade (FullDay for an unknown
// instrument), ordered by zone for a stable result.
func (d *ReportDeps) orderCalendars(orders []*ormo.InOutOrder) []*calendar.Calendar {
	seen := map[*calendar.Calendar]bool{}
	var cals []*calendar.Calendar
	for _, od := range orders {
		cal := d.instrumentOf(od).Calendar()
		if !seen[cal] {
			seen[cal] = true
			cals = append(cals, cal)
		}
	}
	sort.SliceStable(cals, func(i, j int) bool { return cals[i].Zone() < cals[j].Zone() })
	return cals
}

// baseConv converts order amounts to the account base currency, see biz.RuntimeDeps.BaseConv.
func (d *ReportDeps) baseConv(orders []*ormo.InOutOrder) *ormo.BaseConv {
	if d == nil {
		var rt *biz.RuntimeDeps
		return rt.BaseConv("", orders)
	}
	rt := d.bizRuntimeDeps()
	return rt.BaseConv(d.account(), orders)
}

// orderBaseRate returns the rate converting the order's settlement currency to the base currency at its
// exit time (1 for the base currency and for orders without a currency).
func orderBaseRate(conv *ormo.BaseConv, od *ormo.InOutOrder) (float64, bool) {
	cur := od.Currency()
	if cur == "" || conv == nil {
		return 1, true
	}
	at := od.RealExitMS()
	if at <= 0 {
		at = od.RealEnterMS()
	}
	v, ok := conv.Convert(1, cur, at)
	return v, ok
}

func addMissing(list []string, more ...string) []string {
	for _, m := range more {
		if !slices.Contains(list, m) {
			list = append(list, m)
		}
	}
	slices.Sort(list)
	return list
}

// reportDayCloses reads the daily closes of ins on the trading days of grid: the close of the bar of each
// trading day, a date without a bar (the market is closed while another market of the portfolio trades)
// carries the previous close, and dates before the first bar take the first close.
func reportDayCloses(deps *ReportDeps, ins *orm.Instrument, grid *ormo.DayGrid, startMS, endMS int64) ([]float64, *errs.Error) {
	closes := make([]float64, len(grid.Dates))
	queryEnd := deps.replayQueryEndMS(endMS)
	if queryEnd <= startMS || len(grid.Dates) == 0 {
		return closes, nil
	}
	queries, release, err := deps.queries(ins)
	if err != nil {
		return nil, err
	}
	defer release()
	// a trading day can begin (night session, local midnight) before the UTC-aligned start of the window
	_, bars, err := queries.GetOHLCV(ins, "1d", startMS-2*dayMS, queryEnd, 0, false)
	if err != nil {
		return nil, err
	}
	cal := ins.Calendar()
	byDate := make(map[int32]float64, len(bars))
	for _, b := range bars {
		if date, ok := cal.TradingDay(b.Time); ok {
			byDate[date] = b.Close
		}
	}
	return fillDayCloses(byDate, grid.Dates), nil
}

// fillDayCloses aligns closes by date to the grid, carrying the last close forward and the first one back.
func fillDayCloses(byDate map[int32]float64, dates []int32) []float64 {
	closes := make([]float64, len(dates))
	var first float64
	for _, date := range dates { // the earliest close in the grid or after it
		if v, ok := byDate[date]; ok {
			first = v
			break
		}
	}
	last := first
	for i, date := range dates {
		if v, ok := byDate[date]; ok {
			last = v
		}
		closes[i] = last
	}
	return closes
}
