package metrics

import (
	"time"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/pkg/stats"
)

const dayMS = int64(86400000)

// DailyUlcer collects the UTC-day closes of an equity curve before any chart decimation and derives the Ulcer
// metrics from them (stats.UlcerAccumulator). Total equity already includes withdrawn capital, so withdrawals do
// not create drawdowns. DailyEquity is the detail.json "dailyEquity" field: [UTC day end ms, equity], one row per
// day.
type DailyUlcer struct {
	DailyEquity [][2]float64 `json:"dailyEquity,omitempty"`
	acc         stats.UlcerAccumulator
	day         int64
	pending     float64
	lastMS      int64
	tail        bool // DailyEquity's last row is the provisional open-day row appended by Summary
}

// Pending is the equity of the open (not yet closed) day.
func (u *DailyUlcer) Pending() float64 { return u.pending }

// SetOpenDay positions the recorder on a UTC day number with the given open-day equity (tests).
func (u *DailyUlcer) SetOpenDay(day int64, pending float64) { u.day, u.pending = day, pending }

// Invalid reports whether a recorded daily close made the Ulcer metrics undefined (a close <= 0 without AllowZero).
func (u *DailyUlcer) Invalid() bool { return u.acc.Invalid() }

// Record registers the equity at timeMS. startMS is the run start and totalInvest the starting equity, which is
// the first observation of the index.
func (u *DailyUlcer) Record(timeMS int64, equity float64, startMS int64, totalInvest float64) {
	u.dropTail()
	if u.acc.Count() == 0 {
		if totalInvest <= 0 {
			return
		}
		u.acc.Add(totalInvest)
		baselineMS := startMS
		if baselineMS == 0 {
			baselineMS = timeMS
		}
		u.day = baselineMS / dayMS
		u.pending = totalInvest
		u.DailyEquity = append(u.DailyEquity, [2]float64{float64(u.day * dayMS), totalInvest})
	}
	if timeMS < u.lastMS {
		return
	}
	day := timeMS / dayMS
	// A mark exactly at midnight is the close of the preceding day.
	if timeMS > startMS && timeMS%dayMS == 0 {
		day--
	}
	for u.day < day {
		u.acc.Add(u.pending)
		u.DailyEquity = append(u.DailyEquity, [2]float64{float64((u.day + 1) * dayMS), u.pending})
		u.day++
	}
	u.pending, u.lastMS = equity, timeMS
}

// CalendarAccumulator rebuilds the accumulator on the observation days of the portfolio: the UTC-day closes of
// DailyEquity (and the open day's pending equity) kept only where the UTC date is a trading day of at least one
// traded market (calendar.UnionTradingDay). The starting equity is always the first observation. A UTC date on
// which no market trades (weekend, holiday) repeats the previous close, so counting it would dilute the index.
func (u *DailyUlcer) CalendarAccumulator(cals []*calendar.Calendar, liquidated bool) stats.UlcerAccumulator {
	var a stats.UlcerAccumulator
	if liquidated {
		a.AllowZero()
	}
	dateOf := func(ms int64) int32 {
		t := time.UnixMilli(ms).UTC()
		return int32(t.Year()*10000 + int(t.Month())*100 + t.Day())
	}
	for i, row := range u.DailyEquity {
		if i == 0 || calendar.UnionTradingDay(dateOf(int64(row[0])-1), cals...) {
			a.Add(row[1])
		}
	}
	if calendar.UnionTradingDay(dateOf((u.day+1)*dayMS-1), cals...) {
		a.Add(u.pending)
	}
	return a
}

// dropTail removes the provisional open-day row of an earlier Summary, so that it is replaced by the real close
// (same key) instead of being repeated, and a repeated Summary does not stack rows.
func (u *DailyUlcer) dropTail() {
	if u.tail {
		if n := len(u.DailyEquity); n > 0 {
			u.DailyEquity = u.DailyEquity[:n-1]
		}
		u.tail = false
	}
}

// ClampForLiquidation prepares the recorder for an account at 0 from a liquidation on: closes <= 0 before it (the
// bankruptcy bar itself, or a stale cached unrealized profit) made the metrics undefined, so such closes now count
// as 0, and zero equity is allowed from here on.
func (u *DailyUlcer) ClampForLiquidation() {
	if u.acc.Invalid() || u.pending < 0 {
		var a stats.UlcerAccumulator
		a.AllowZero()
		for i := range u.DailyEquity {
			u.DailyEquity[i][1] = max(u.DailyEquity[i][1], 0)
			a.Add(u.DailyEquity[i][1])
		}
		u.acc = a
		u.pending = max(u.pending, 0)
	}
	u.acc.AllowZero()
}

// Summary closes the open day provisionally (a tail row in DailyEquity, replaced by the real close later) and
// returns the Ulcer index and Ulcer performance index over the window [startMS, endMS]. ok is false when no equity
// has been recorded (the chart samples cannot recover drawdowns lost to decimation). cals are the traded
// calendars: when any is not 24x7 the index is observed on trading days only.
func (u *DailyUlcer) Summary(startMS, endMS int64, cals []*calendar.Calendar, liquidated bool) (index, performance *float64, ok bool) {
	if u.acc.Count() == 0 {
		return nil, nil, false
	}
	years := float64(endMS-startMS) / (stats.UlcerYearDays * float64(dayMS))
	a := u.acc
	a.Add(u.pending)
	u.dropTail()
	if HasCalendarDays(cals) {
		a = u.CalendarAccumulator(cals, liquidated)
	}
	tailKey := float64((u.day + 1) * dayMS)
	if n := len(u.DailyEquity); n == 0 || u.DailyEquity[n-1][0] < tailKey {
		u.DailyEquity = append(u.DailyEquity, [2]float64{tailKey, u.pending})
		u.tail = true
	}
	index, performance, _ = a.Performance(years, 0)
	return index, performance, true
}
