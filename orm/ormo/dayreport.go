package ormo

import (
	"math"
	"slices"
	"sort"
	"time"

	"github.com/banbox/banbot/market/calendar"
)

// BaseConv converts amounts to the account base currency with an FX provider. A nil *BaseConv, a nil Rate or
// an empty Base means "no conversion": amounts in a currency other than Base are then unavailable.
type BaseConv struct {
	Base string
	Rate func(from, to string, tsMS int64) (rate float64, ok bool)
}

// Convert values amount of currency from in the base currency as of tsMS. An empty from and from == Base are
// already in base. ok is false when no FX rate is available; the amount is then NOT converted (0 is returned)
// and callers must report the currency as unavailable instead of using the 0.
func (c *BaseConv) Convert(amount float64, from string, tsMS int64) (float64, bool) {
	if c == nil {
		return amount, from == ""
	}
	if from == "" || from == c.Base {
		return amount, true
	}
	if c.Rate == nil || c.Base == "" {
		return 0, false
	}
	rate, ok := c.Rate(from, c.Base, tsMS)
	if !ok || rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
		return 0, false
	}
	return amount * rate, true
}

// DayGrid is the ordered list of observation dates (YYYYMMDD) of a daily series: the union of the trading days
// of the calendars of a portfolio.
type DayGrid struct {
	Dates []int32
}

func dateToTime(date int32) time.Time {
	return time.Date(int(date/10000), time.Month(date/100%100), int(date%100), 0, 0, 0, 0, time.UTC)
}

func timeToDate(t time.Time) int32 {
	return int32(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

// NewDayGrid lists the dates from the trading day of startMS to the trading day of endMS that are a trading
// day of at least one calendar of cals (nil or FullDay: every date). startMS and endMS are mapped to dates
// with each calendar's own zone and the widest range wins.
func NewDayGrid(startMS, endMS int64, cals ...*calendar.Calendar) *DayGrid {
	first, last := int32(0), int32(0)
	if len(cals) == 0 {
		cals = []*calendar.Calendar{calendar.FullDay}
	}
	for _, c := range cals {
		if c == nil {
			c = calendar.FullDay
		}
		a, b := calDate(c, startMS, false), calDate(c, endMS, true)
		if first == 0 || a < first {
			first = a
		}
		if b > last {
			last = b
		}
	}
	g := &DayGrid{}
	if first == 0 || last < first {
		return g
	}
	for t := dateToTime(first); timeToDate(t) <= last; t = t.AddDate(0, 0, 1) {
		if date := timeToDate(t); calendar.UnionTradingDay(date, cals...) {
			g.Dates = append(g.Dates, date)
		}
	}
	return g
}

// TradingDate is the trading date (YYYYMMDD) ts belongs to on cal. Between trading days (a weekend, after the
// close of a market with a date change) it is the date of the next trading day, or of the previous one when
// prev is true. nil cal is FullDay: the UTC date.
func TradingDate(cal *calendar.Calendar, ts int64, prev bool) int32 { return calDate(cal, ts, prev) }

// calDate is the trading date of ts in cal; the closing instant belongs to the closing day; between trading
// days it is the next one (forward) or the previous one.
func calDate(cal *calendar.Calendar, ts int64, prev bool) int32 {
	if cal == nil {
		cal = calendar.FullDay
	}
	if d, ok := cal.TradingDay(ts); ok {
		return d
	}
	// the closing instant itself (a fill stamped with the close of the last bar) belongs to the closing day
	if d, ok := cal.TradingDay(ts - 1); ok {
		return d
	}
	if prev {
		if pc, ok := cal.PrevClose(ts); ok {
			if d, ok2 := cal.TradingDay(pc - 1); ok2 {
				return d
			}
		}
	} else if no, ok := cal.NextOpen(ts); ok {
		if d, ok2 := cal.TradingDay(no); ok2 {
			return d
		}
	}
	return timeToDate(time.UnixMilli(ts).UTC())
}

// Index is the position of the first grid date at or after the trading date of ts in cal, len(Dates)-1 past
// the end and 0 for an empty grid.
func (g *DayGrid) Index(cal *calendar.Calendar, ts int64) int {
	if len(g.Dates) == 0 {
		return 0
	}
	date := calDate(cal, ts, false)
	i := sort.Search(len(g.Dates), func(i int) bool { return g.Dates[i] >= date })
	return min(i, len(g.Dates)-1)
}

// DayReturns is the result of CalcDayReturns. Returns are base currency amounts per grid date. FXMissing
// lists the currencies whose orders could not be converted: those orders are excluded from Returns, so a
// non-empty FXMissing means the series is incomplete and must be flagged as such in the report.
type DayReturns struct {
	Returns   []float64
	Off, End  int
	FXMissing []string
}

// CalcDayReturns is CalcUnitReturns on trading days: unit i is grid.Dates[i], an order's units run from the
// trading day of its entry to the trading day of its exit (both of cal, the calendar of the instrument),
// closes holds one close per grid date (a market's closed dates carry the last close), and each order's
// amounts are converted to the base currency with conv at the order's exit time. Orders whose currency cannot be converted are skipped
// and reported in FXMissing.
func CalcDayReturns(odList []*InOutOrder, closes []float64, grid *DayGrid, cal *calendar.Calendar, conv *BaseConv) DayReturns {
	res := DayReturns{Returns: make([]float64, len(grid.Dates))}
	missing := map[string]bool{}
	first := true
	for _, od := range odList {
		entryMS, exitMS := od.RealEnterMS(), od.RealExitMS()
		if exitMS <= entryMS || od.Enter == nil || od.Exit == nil {
			continue
		}
		rate := float64(1)
		if cur := od.Currency(); conv != nil || cur != "" {
			v, ok := conv.Convert(1, cur, exitMS)
			if !ok {
				missing[cur] = true
				continue
			}
			rate = v
		}
		eIdx, xIdx := grid.Index(cal, entryMS), grid.Index(cal, exitMS)
		if xIdx < eIdx {
			xIdx = eIdx
		}
		if first {
			res.Off, first = eIdx, false
		}
		dirt := float64(1)
		if od.Short {
			dirt = -1
		}
		entryPrice, exitPrice := od.Enter.Average, od.Exit.Average
		holdNum := xIdx - eIdx + 1
		priceStep := (exitPrice - entryPrice) / float64(holdNum)
		posPrice := entryPrice + priceStep
		enterCost := od.EnterCost()
		openPrice := entryPrice
		for k := eIdx; k <= xIdx; k++ {
			closePrice := exitPrice
			if k < xIdx {
				if k < len(closes) {
					closePrice = closes[k]
				} else {
					closePrice = posPrice
				}
			}
			ret := (closePrice - openPrice) / entryPrice * dirt * enterCost
			if k == eIdx {
				ret -= od.Enter.FeeQuote
			}
			if k == xIdx {
				ret -= od.Exit.FeeQuote
			}
			res.Returns[k] += ret * rate
			openPrice = closePrice
			posPrice += priceStep
		}
		res.End = xIdx + 1
	}
	for cur := range missing {
		res.FXMissing = append(res.FXMissing, cur)
	}
	slices.Sort(res.FXMissing)
	return res
}

// CalcUnitReturnsConv is CalcUnitReturns on the uniform tfMSecs grid (24x7 instruments) with base currency
// conversion: the orders of each settlement currency are computed separately and scaled by the rate at the
// latest exit of the group. Orders in the base currency (or without a ledger currency) are unscaled, so a
// single-currency account gets exactly CalcUnitReturns. A currency without a rate is listed in FXMissing and
// its orders are excluded.
func CalcUnitReturnsConv(odList []*InOutOrder, closes []float64, startMS, endMS, tfMSecs int64, conv *BaseConv) DayReturns {
	groups := map[string][]*InOutOrder{}
	var curs []string
	for _, od := range odList {
		cur := od.Currency()
		if conv != nil && cur == conv.Base {
			cur = ""
		}
		if _, ok := groups[cur]; !ok {
			curs = append(curs, cur)
		}
		groups[cur] = append(groups[cur], od)
	}
	slices.Sort(curs)
	res := DayReturns{Returns: make([]float64, max(0, int((endMS-startMS)/tfMSecs)))}
	first := true
	for _, cur := range curs {
		ods := groups[cur]
		rate := float64(1)
		if cur != "" {
			lastExit := int64(0)
			for _, od := range ods {
				lastExit = max(lastExit, od.RealExitMS())
			}
			v, ok := conv.Convert(1, cur, lastExit)
			if !ok {
				res.FXMissing = append(res.FXMissing, cur)
				continue
			}
			rate = v
		}
		rets, off, end := CalcUnitReturns(ods, closes, startMS, endMS, tfMSecs)
		for i, v := range rets {
			res.Returns[i] += v * rate
		}
		if first || off < res.Off {
			res.Off = off
		}
		res.End = max(res.End, end)
		first = false
	}
	return res
}
