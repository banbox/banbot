package live

import (
	"slices"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/orm/ormo"
)

const tradingDayLookbackMS = int64(10 * 86400000)

// orderCalendar is the trading calendar of the instrument an order trades (FullDay when unknown).
func (h *apiHandlers) orderCalendar(od *ormo.InOutOrder) *calendar.Calendar {
	if h.deps == nil || h.deps.Symbols == nil || od == nil {
		return calendar.FullDay
	}
	return h.deps.Symbols.BySID(int32(od.Sid)).Calendar()
}

// onCurrentTradingDay reports whether atMS is on the trading day of nowMS in the calendar of the instrument:
// the day rolls at the instrument's own close, not at the UTC midnight. Outside a trading day "now" is the
// last trading day.
func onCurrentTradingDay(cal *calendar.Calendar, atMS, nowMS int64) bool {
	return ormo.TradingDate(cal, atMS, false) == ormo.TradingDate(cal, nowMS, true)
}

// dayPnL sums the profit of the orders in the account base currency. fxMissing lists the settlement currencies
// without a rate: their orders are left out of the sum.
func dayPnL(orders []*ormo.InOutOrder, conv *ormo.BaseConv, atMS func(*ormo.InOutOrder) int64) (sum float64, fxMissing []string) {
	for _, od := range orders {
		v, ok := conv.Convert(od.Profit, od.Currency(), atMS(od))
		if !ok {
			fxMissing = addMissingCurrencies(fxMissing, od.Currency())
			continue
		}
		sum += v
	}
	return sum, fxMissing
}

// addMissingCurrencies adds currencies to a sorted set.
func addMissingCurrencies(list []string, more ...string) []string {
	for _, cur := range more {
		if !slices.Contains(list, cur) {
			list = append(list, cur)
		}
	}
	slices.Sort(list)
	return list
}
