package biz

import (
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/utils"
)

// Bar arithmetic of the order managers. A bar ends at its own EndMS and "N bars later" counts the bars the
// instrument's calendar expects, never N fixed timeframes: a session-grid bar can be shorter than its timeframe
// (cut by a close), longer on the wall clock (a break inside it), and labelled by a midnight that is not its
// open (daily bars; before the label when the day begins with a night session). Around the clock every helper
// is the fixed-length epoch arithmetic it replaces, value for value.

// sessionCalendar returns the calendar of ins when it has trading sessions, nil when ins is unknown or trades
// around the clock (the callers then use the epoch arithmetic).
func sessionCalendar(ins *orm.Instrument) *calendar.Calendar {
	if ins == nil {
		return nil
	}
	if cal := ins.Calendar(); !cal.Full() {
		return cal
	}
	return nil
}

// barRoundMS is the key of the entry round nowMS belongs to (max_simul_open counts entries per round): the
// label of the bar of tf that is not closed at nowMS. At a bar's close that is the next bar, also when the
// close is followed by a break, a night or a weekend.
func barRoundMS(ins *orm.Instrument, tf string, nowMS int64) int64 {
	tfMS := int64(utils.TFToSecs(tf) * 1000)
	if cal := sessionCalendar(ins); cal != nil {
		return cal.Align(tfMS, nowMS)
	}
	return utils.AlignTfMSecs(nowMS, tfMS)
}

// barsAheadEndMS is the time n bars of tf after nowMS: the end of the n-th bar that begins to trade at or after
// nowMS (StopEnterBars / EnterReq.StopBars expiry). A bar that is already trading at nowMS is not counted.
func barsAheadEndMS(ins *orm.Instrument, tf string, nowMS int64, n int) int64 {
	tfMS := int64(utils.TFToSecs(tf)) * 1000
	cal := sessionCalendar(ins)
	if cal == nil || n <= 0 || tfMS <= 0 {
		return nowMS + int64(n)*tfMS
	}
	first := cal.Align(tfMS, nowMS)
	if barTradeOpen(cal, tfMS, first) < nowMS {
		first = cal.NextBar(tfMS, first)
	}
	return cal.BarEnd(tfMS, cal.BarsAhead(tfMS, first, n-1))
}

// barsElapsed is the number of bars of tf that traded between fromMS and toMS, with the bars holding the two
// instants counted by the share of their trading time that lies between them.
func barsElapsed(ins *orm.Instrument, tf string, fromMS, toMS int64) float64 {
	tfMS := int64(utils.TFToSecs(tf) * 1000)
	if tfMS <= 0 {
		return 0
	}
	cal := sessionCalendar(ins)
	if cal == nil {
		return float64(toMS-fromMS) / float64(tfMS)
	}
	if toMS <= fromMS {
		return 0
	}
	from, to := cal.Align(tfMS, fromMS), cal.Align(tfMS, toMS)
	return float64(cal.BarCount(tfMS, from, to)) - barProgress(cal, tfMS, from, fromMS) + barProgress(cal, tfMS, to, toMS)
}

// barTradeOpen is the first instant the bar labelled label trades at. Calendar.BarOpen is the label itself for
// an intraday bar and for a daily bar that begins with a day session (its midnight); the first session then
// begins after the closed stretch that follows it.
func barTradeOpen(cal *calendar.Calendar, tfMS, label int64) int64 {
	open := cal.BarOpen(tfMS, label)
	if !cal.IsOpen(open) {
		if next, ok := cal.NextOpen(open); ok && next < cal.BarEnd(tfMS, label) {
			return next
		}
	}
	return open
}

// barProgress is the share of the trading time of the bar labelled label that has passed at ts.
func barProgress(cal *calendar.Calendar, tfMS, label, ts int64) float64 {
	open, end := barTradeOpen(cal, tfMS, label), cal.BarEnd(tfMS, label)
	if ts <= open || end <= open {
		return 0
	}
	if ts >= end {
		return 1
	}
	total, done := end-open, ts-open
	for _, g := range cal.ClosedRanges(open, end) {
		total -= g[1] - g[0]
		if ts > g[0] {
			done -= min(ts, g[1]) - g[0]
		}
	}
	if total <= 0 {
		return 0
	}
	return float64(done) / float64(total)
}

// seriesBarOpenMS is the time the bar of evt begins to trade: its label, or the first session of a daily or
// longer session-grid bar.
func seriesBarOpenMS(evt *orm.DataSeries) int64 {
	if cal := sessionCalendar(evt.Ins); cal != nil && evt.TimeFrame != "" {
		return barTradeOpen(cal, int64(utils.TFToSecs(evt.TimeFrame))*1000, evt.TimeMS)
	}
	return evt.TimeMS
}
