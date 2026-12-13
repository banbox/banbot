package calendar

// Calendar queries that do not depend on a timeframe. They are nil-safe where the data path may hold a nil
// calendar, which stands for FullDay.

// without bars is not a hole there.
func (c *Calendar) HolidaysKnown() bool {
	return c == nil || !c.guess
}

// IsOpenAt is IsOpen for callers that may hold a nil calendar (always open).
func (c *Calendar) IsOpenAt(ts int64) bool {
	return c == nil || c.full || c.IsOpen(ts)
}

// between the epoch fast path and the session path.
func (c *Calendar) Full() bool {
	return c == nil || c.full
}

// of a break). ok is false when there is none inside Range; FullDay never closes.
func (c *Calendar) NextClose(ts int64) (int64, bool) {
	if c == nil || c.full || ts < c.rangeStart {
		return 0, false
	}
	i := c.segAfter(ts)
	if i >= len(c.segs) {
		return 0, false
	}
	return c.segs[i].end, true
}

// weekends and holidays. It is nil on an always-open calendar. Time outside Range counts as closed.
func (c *Calendar) ClosedRanges(startMS, endMS int64) [][2]int64 {
	if c == nil || c.full || endMS <= startMS {
		return nil
	}
	var res [][2]int64
	cur := startMS
	for cur < endMS {
		i := c.segAfter(cur)
		if i >= len(c.segs) {
			res = append(res, [2]int64{cur, endMS})
			break
		}
		s := &c.segs[i]
		if s.start > cur {
			res = append(res, [2]int64{cur, min(s.start, endMS)})
		}
		cur = s.end
	}
	return res
}

// when neither names a trading day; ts is returned unchanged on an always-open calendar.
func (c *Calendar) DayLabel(ts int64) (label int64, ok bool) {
	if c == nil || c.full {
		return ts, true
	}
	day := Grid{c: c, ms: msDay, secs: secsDay}
	if start, _, ok := day.bucket(ts); ok {
		return start, true
	}
	date := dateOfEpochDay(int(floorDiv(ts, msDay)))
	lo, hi := 0, len(c.days)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if c.days[m].Date < date {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(c.days) && c.days[lo].Date == date {
		return c.dayMid[lo], true
	}
	return ts, false
}

// close.
func (c *Calendar) TradingDayAt(ts int64) (open, close int64, ok bool) {
	if c == nil || c.full || ts < c.rangeStart {
		return 0, 0, false
	}
	// The first segment ending at or after ts: ts-1 keeps the close inside its day.
	i := c.segAfter(ts - 1)
	if i >= len(c.segs) {
		return 0, 0, false
	}
	d := c.segs[i].day
	open, close = c.segs[c.daySeg[d]].start, c.dayEnd[d]
	if ts < open || ts > close {
		return 0, 0, false
	}
	return open, close, true
}

// the open" is SinceOpen >= N*60000). ok is false when ts is not inside a trading day, see TradingDayAt.
func (c *Calendar) SinceOpen(ts int64) (int64, bool) {
	open, _, ok := c.TradingDayAt(ts)
	if !ok {
		return 0, false
	}
	return ts - open, true
}

// inside a trading day, see TradingDayAt.
func (c *Calendar) ToClose(ts int64) (int64, bool) {
	_, closeMS, ok := c.TradingDayAt(ts)
	if !ok {
		return 0, false
	}
	return closeMS - ts, true
}
