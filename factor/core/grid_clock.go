package fcore

import (
	"math"

	"github.com/banbox/banbot/market/calendar"
)

// GridClock is the decision grid of a factor run: the instants at which a bar of the decision timeframe closes.
// It is the one rule shared by the replay engine, the live engine and the shared live sources, and it is the
// time-series engine's rule: it only asks the market's calendar.Grid where its bars end.
//
//   - Around the clock (no calendar, calendar.FullDay): bars are fixed-length buckets of the epoch grid
//     (offset + k*interval; the offset is 0, the origin of 3d/1w buckets, or the run's own start), so a daily
//     bar closes at a UTC midnight.
//   - On a session calendar: a bar closes at the real end of its trading time (Grid.BarEnd). A daily bar is
//     labelled with the local midnight of its trading day and closes at that day's last session end (15:00 in
//     Shanghai); an hourly bar of a 09:30 market closes at 10:30, 11:30, 14:00, 15:00. The grid never
//     coincides with UTC multiples, and weekly/monthly bars close on the last trading day of the period.
//
// A decision at grid time T therefore sees exactly the bars that ended at or before T (Snapshot rows have
// EventTime = the bar's end): a bar labelled with a midnight becomes visible at its close, never at its label.
type GridClock struct {
	interval int64
	offset   int64
	grid     calendar.Grid
	cal      *calendar.Calendar
	session  bool
}

// EpochClock is the grid of fixed-length buckets: offset + k*interval.
func EpochClock(interval, offset int64) GridClock {
	return GridClock{interval: interval, offset: offset}
}

// CalendarClock is the grid of the bars of interval on cal. A nil or around-the-clock calendar gives the epoch
// grid with origin 0 (callers that anchor the epoch grid elsewhere use EpochClock).
func CalendarClock(interval int64, cal *calendar.Calendar) GridClock {
	if cal.Full() {
		return EpochClock(interval, 0)
	}
	return GridClock{interval: interval, grid: cal.Bind(interval), cal: cal, session: true}
}

// Session reports whether the grid follows a session calendar.
func (c GridClock) Session() bool { return c.session }

// Interval is the decision timeframe in milliseconds.
func (c GridClock) Interval() int64 { return c.interval }

// Calendar is the calendar of a session grid; nil on the epoch grid.
func (c GridClock) Calendar() *calendar.Calendar {
	if c.session {
		return c.cal
	}
	return nil
}

// IsGrid reports whether a bar closes at t. A session grid answers false outside its calendar's range.
func (c GridClock) IsGrid(t int64) bool {
	if t <= 0 {
		return false
	}
	if !c.session {
		return (t-c.offset)%c.interval == 0
	}
	end, ok := c.last(t)
	return ok && end == t
}

// last is the end of the last bar that ended at or before t, ok when the calendar knows it.
func (c GridClock) last(t int64) (int64, bool) {
	_, end, ok := c.grid.PrevBucket(t)
	return end, ok && end <= t
}

// Floor is the last grid time at or before t; ok is false when there is none inside the calendar.
func (c GridClock) Floor(t int64) (int64, bool) {
	if !c.session {
		r := (t - c.offset) % c.interval
		if r < 0 {
			r += c.interval
		}
		return t - r, true
	}
	return c.last(t)
}

// Next is the first grid time strictly after t; math.MaxInt64 when the calendar ends first.
func (c GridClock) Next(t int64) int64 {
	if !c.session {
		r := (t - c.offset) % c.interval
		if r < 0 {
			r += c.interval
		}
		if t > math.MaxInt64-c.interval {
			return math.MaxInt64
		}
		return t - r + c.interval
	}
	lo, hi := c.cal.Range()
	if t >= hi {
		return math.MaxInt64
	}
	if t < lo {
		t = lo
	}
	next := c.grid.BarEnd(c.grid.Align(t))
	if next <= t || next > hi {
		return math.MaxInt64
	}
	return next
}

// Back is a time n bars before t: an epoch grid steps n intervals back, a session grid returns the label of
// the bar n bars before the bar open at t. ok is false when the calendar does not reach that far.
func (c GridClock) Back(t int64, n int) (int64, bool) {
	if !c.session {
		return t - int64(n)*c.interval, true
	}
	return c.grid.StartOf(t, n)
}
