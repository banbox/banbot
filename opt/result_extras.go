package opt

import (
	"slices"

	"github.com/banbox/banbot/orm/ormo"
)

// DetailExtras are the additive detail.json fields of schema version 1 that are computed at collect time from the
// orders and the daily equity. Always emitted (empty list or object instead of null); BTResult embeds it.
type DetailExtras struct {
	// DailyReturns are the returns between consecutive observation-day closes of dailyEquity, rows of
	// [UTC day end ms, return]; the observation days are the ones annualDays counts (trading days of the traded
	// calendars, every UTC day for 24x7 markets). Annualise with annualDays.
	DailyReturns [][2]float64 `json:"dailyReturns"`
	// FeeBreakdown itemises totFee by fee component, in the base currency.
	FeeBreakdown FeeBreakdown `json:"feeBreakdown"`
}

func (e *DetailExtras) normalize() {
	if e.DailyReturns == nil {
		e.DailyReturns = [][2]float64{}
	}
	if e.FeeBreakdown.Daily == nil {
		e.FeeBreakdown.Daily = []FeeDay{}
	}
}

// FeeAmounts are fee amounts by component (the itemisation of ormo.FeeItems). Unitemised is the part of the fees of
// orders whose ledger recorded no components (orders of a run before the itemisation, or a fee the ledger booked
// as one total), so Commission + Tax + Transfer + Exchange + Other + Unitemised equals the fees counted in totFee.
type FeeAmounts struct {
	Commission float64 `json:"commission"`
	Tax        float64 `json:"tax"` // stamp duty and other transaction taxes
	Transfer   float64 `json:"transfer"`
	Exchange   float64 `json:"exchange"`
	Other      float64 `json:"other"` // regulatory, clearing and unclassified components
	Unitemised float64 `json:"unitemised"`
}

func (a *FeeAmounts) addItems(items ormo.FeeItems, rate float64) {
	a.Commission += items.Commission * rate
	a.Tax += items.Tax * rate
	a.Transfer += items.Transfer * rate
	a.Exchange += items.Exchange * rate
	a.Other += items.Other * rate
}

// FeeDay is the fees booked on one trading day: entry fees on the trading day of the entry fill, exit fees on
// that of the exit fill, both on the calendar of the order's instrument.
type FeeDay struct {
	Date int32 `json:"date"` // YYYYMMDD
	FeeAmounts
}

// FeeBreakdown is the totals of FeeAmounts over all orders and per trading day (ascending by date; days without
// fees are absent). Amounts of an order are converted to the base currency with the rate that converts its profit
// into totProfit, so the total equals totFee; orders without an FX rate are excluded like they are from totFee.
type FeeBreakdown struct {
	FeeAmounts
	Daily []FeeDay `json:"daily"`
}

type feeAccumulator struct {
	total FeeAmounts
	daily map[int32]*FeeAmounts
}

// add books the fees of an order converted with rate. dateOf maps a fill time to the trading date.
func (f *feeAccumulator) add(od *ormo.InOutOrder, rate float64, dateOf func(ms int64) int32) {
	var ledger *ormo.OrderLedger
	if od.Enter != nil || od.Exit != nil {
		ledger = od.Ledger()
	}
	book := func(fee float64, items ormo.FeeItems, ms int64) {
		var part FeeAmounts
		part.addItems(items, rate)
		part.Unitemised = fee*rate - items.Total()*rate
		if part == (FeeAmounts{}) {
			return
		}
		f.total.merge(part)
		if f.daily == nil {
			f.daily = map[int32]*FeeAmounts{}
		}
		date := dateOf(ms)
		if f.daily[date] == nil {
			f.daily[date] = &FeeAmounts{}
		}
		f.daily[date].merge(part)
	}
	var enterItems, exitItems ormo.FeeItems
	if ledger != nil {
		enterItems, exitItems = ledger.EnterFees, ledger.ExitFees
	}
	if od.Enter != nil {
		book(od.Enter.FeeQuote, enterItems, od.RealEnterMS())
	}
	if od.Exit != nil {
		book(od.Exit.FeeQuote, exitItems, od.RealExitMS())
	}
}

func (a *FeeAmounts) merge(b FeeAmounts) {
	a.Commission += b.Commission
	a.Tax += b.Tax
	a.Transfer += b.Transfer
	a.Exchange += b.Exchange
	a.Other += b.Other
	a.Unitemised += b.Unitemised
}

func (f *feeAccumulator) result() FeeBreakdown {
	out := FeeBreakdown{FeeAmounts: f.total, Daily: make([]FeeDay, 0, len(f.daily))}
	for date, amounts := range f.daily {
		out.Daily = append(out.Daily, FeeDay{Date: date, FeeAmounts: *amounts})
	}
	slices.SortFunc(out.Daily, func(a, b FeeDay) int { return int(a.Date) - int(b.Date) })
	return out
}
