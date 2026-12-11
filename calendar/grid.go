package calendar

// Bar-grid helpers for callers that work with timeframes in milliseconds and cannot propagate "unknown": the
// data paths that used to floor timestamps to an epoch grid. They are total functions. On FullDay, and on a nil
// calendar, which stands for FullDay, they are exactly the epoch arithmetic they replace. On a session calendar
// they follow Bucket, and where the calendar cannot answer (a timestamp outside Range, a timeframe that is not
// a whole number of seconds, a week or month that is not completely covered) they fall back to the fixed-length
// epoch grid instead of failing, so a missing calendar extension degrades to the old behaviour. Code that must
// know whether an answer is exact uses Bucket, ExpectedBars and StartOfBars, which report ok.

// epochAlign floors ts to the fixed-length epoch grid of tfMS (the FullDay grid).
func epochAlign(tfMS, ts int64) int64 {
	if tfMS <= 0 {
		return ts
	}
	off := int64(0)
	if tfMS >= 3*msDay {
		if tfMS%(3*msDay) == 0 {
			off = msDay
		} else if tfMS%(7*msDay) == 0 {
			off = 4 * msDay
		}
	}
	r := (ts - off) % tfMS
	if r < 0 {
		r += tfMS
	}
	return ts - r
}

// session reports whether c answers from session data for tfMS, and the timeframe in seconds.
func (c *Calendar) session(tfMS int64) (int, bool) {
	if c == nil || c.full || tfMS < 1000 || tfMS%1000 != 0 {
		return 0, false
	}
	return int(tfMS / 1000), true
}

// HolidaysKnown reports whether the listed trading days are authoritative. It is false for a calendar expanded
// from recurring session templates (Options.HolidaysUnknown): some listed days did not trade, so a whole day
// without bars is not a hole there.
func (c *Calendar) HolidaysKnown() bool {
	return c == nil || !c.guess
}

// Align returns the start of the first bar of tfMS that is not closed at ts: the bar holding ts, or the next one
// when ts is outside trading time. Every bar that starts before the result has ended at or before ts, so it is
// the exclusive upper bound, by bar start, of the bars that are complete at ts, and the label of the bar that is
// forming. The label of a daily or longer bar is the local midnight of its first trading day, which can be
// later than ts during a night session.
func (c *Calendar) Align(tfMS, ts int64) int64 {
	tf, ok := c.session(tfMS)
	if !ok {
		return epochAlign(tfMS, ts)
	}
	if start, _, ok := c.bucket(tf, ts); ok {
		return start
	}
	if ts >= c.rangeStart && ts < c.rangeEnd {
		if x := c.index(tf); x != nil {
			ord, _ := c.locate(x, ts)
			if start, _, ok := c.byOrd(x, ord); ok {
				return start
			}
		}
	}
	return epochAlign(tfMS, ts)
}

// BarEnd returns the end of the bar of tfMS labelled start: the real end of its last trading time. A label the
// calendar does not know ends one fixed timeframe later.
func (c *Calendar) BarEnd(tfMS, start int64) int64 {
	if tf, ok := c.session(tfMS); ok {
		if s, end, ok := c.bucket(tf, start); ok && s == start {
			return end
		}
	}
	return start + tfMS
}

// NextBar returns the label of the bar of tfMS that follows the one labelled start.
func (c *Calendar) NextBar(tfMS, start int64) int64 {
	if tf, ok := c.session(tfMS); ok {
		if next, _, ok := c.NextBucket(tf, start); ok && next > start {
			return next
		}
	}
	return start + tfMS
}

// PrevBar returns the label of the bar of tfMS that precedes the one labelled start.
func (c *Calendar) PrevBar(tfMS, start int64) int64 {
	if tf, ok := c.session(tfMS); ok {
		if s, ok := c.StartOfBars(tf, c.BarEnd(tfMS, start), 2); ok && s < start {
			return s
		}
	}
	return start - tfMS
}

// BarCount returns the number of bars of tfMS whose start is in [startMS, endMS): ExpectedBars, with the
// fixed-length count as the fallback.
func (c *Calendar) BarCount(tfMS, startMS, endMS int64) int {
	if endMS <= startMS || tfMS <= 0 {
		return 0
	}
	if tf, ok := c.session(tfMS); ok {
		if n, ok := c.ExpectedBars(tf, startMS, endMS); ok {
			return n
		}
	}
	first := epochAlign(tfMS, startMS)
	if first < startMS {
		first += tfMS
	}
	if first >= endMS {
		return 0
	}
	return int((endMS-first-1)/tfMS) + 1
}

// BarsBack returns the label of the bar n bars before the bar that is open at endMS, so that n complete bars
// lie between the result and endMS: StartOfBars, the warm-up back-calculation, with n fixed-length timeframes
// before the aligned end as the fallback.
func (c *Calendar) BarsBack(tfMS, endMS int64, n int) int64 {
	if n < 0 {
		n = 0
	}
	if tf, ok := c.session(tfMS); ok {
		if start, ok := c.StartOfBars(tf, endMS, n); ok {
			return start
		}
	}
	return epochAlign(tfMS, endMS) - int64(n)*tfMS
}

// IsOpenAt is IsOpen for callers that may hold a nil calendar (always open).
func (c *Calendar) IsOpenAt(ts int64) bool {
	return c == nil || c.full || c.IsOpen(ts)
}

// Full reports whether c trades around the clock: FullDay, or nil which stands for it. It is the only switch
// between the epoch fast path and the session path.
func (c *Calendar) Full() bool {
	return c == nil || c.full
}

// Slot returns the bar of tfMS that a source row starting at ts is aggregated into. shiftMS moves the row
// forward first (pre-fire: a bar is closed that much before its real end); it is ignored on a session calendar
// when the shifted instant falls outside trading time. A row outside trading time joins the bar that closes at
// that very instant when there is one (a closing print stamped with the session end), otherwise the first bar
// that is not closed yet (an opening auction stamped before the open).
func (c *Calendar) Slot(tfMS, shiftMS, ts int64) (start, end int64) {
	tf, ok := c.session(tfMS)
	if !ok {
		start = epochAlign(tfMS, ts+shiftMS)
		return start, start + tfMS
	}
	if shiftMS != 0 {
		if start, end, ok = c.bucket(tf, ts+shiftMS); ok {
			return start, end
		}
	}
	if start, end, ok = c.bucket(tf, ts); ok {
		return start, end
	}
	if ts >= c.rangeStart && ts < c.rangeEnd {
		if x := c.index(tf); x != nil {
			ord, _ := c.locate(x, ts)
			if start, end, ok = c.byOrd(x, ord-1); ok && end == ts {
				return start, end
			}
			if start, end, ok = c.byOrd(x, ord); ok {
				return start, end
			}
		}
	}
	start = epochAlign(tfMS, ts)
	return start, start + tfMS
}

// SlotDone reports whether the source row of fromMS that starts at subStart completes the bar of tfMS labelled
// start: the row ends, after the pre-fire shift, at or past the end of the bar.
func (c *Calendar) SlotDone(tfMS, fromMS, shiftMS, subStart, start int64) bool {
	if _, ok := c.session(tfMS); !ok {
		return epochAlign(tfMS, subStart+fromMS+shiftMS) > start
	}
	return c.BarEnd(fromMS, subStart)+shiftMS >= c.BarEnd(tfMS, start)
}

// NextClose returns the first time after ts at which bar-forming trading stops (the close of a day or the start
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

// FirstBar returns the label of the first bar of tfMS that starts at or after ts.
func (c *Calendar) FirstBar(tfMS, ts int64) int64 {
	start := c.Align(tfMS, ts)
	if start < ts {
		// The bar holding ts began before it. (A daily or longer bar is labelled by a midnight that can be later
		// than its first trading time, so an earlier label always means an earlier beginning.)
		return c.NextBar(tfMS, start)
	}
	return start
}

// ClosedRanges returns the stretches of [startMS, endMS) without bar-forming trading, in order: breaks, nights,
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

// DayOf returns the trading day a bar of tfMS labelled start belongs to as the time span of its bar-forming
// trading: the first open and the last close of that day. ok is false when the calendar does not know the bar
// or the timeframe is a day or longer.
func (c *Calendar) DayOf(tfMS, start int64) (open, close int64, ok bool) {
	if _, sess := c.session(tfMS); !sess || tfMS >= msDay {
		return 0, 0, false
	}
	i := c.segAfter(start)
	if i >= len(c.segs) || start < c.segs[i].start {
		return 0, 0, false
	}
	d := c.segs[i].day
	return c.segs[c.daySeg[d]].start, c.dayEnd[d], true
}

// DayLabel maps the timestamp a data vendor keys a daily bar with onto the label of that trading day: its
// local midnight. Vendors key daily bars by date, expressed as the UTC midnight of the date, the exchange's
// local midnight or the session open. A timestamp inside a trading day (from its local midnight or first
// bar-forming session to its close) belongs to that day; otherwise the UTC date of the timestamp names the
// trading day (the UTC midnight of a date falls on the previous local evening west of Greenwich). ok is false
// when neither names a trading day; ts is returned unchanged on an always-open calendar.
func (c *Calendar) DayLabel(ts int64) (label int64, ok bool) {
	if c == nil || c.full {
		return ts, true
	}
	if start, _, ok := c.bucket(secsDay, ts); ok {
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

// BarsAhead returns the label of the bar n bars after the first bar that starts at or after startMS: the
// exclusive end, by label, of n bars beginning there. The fallback is n fixed-length timeframes.
func (c *Calendar) BarsAhead(tfMS, startMS int64, n int) int64 {
	if n < 0 {
		n = 0
	}
	if tf, ok := c.session(tfMS); ok && startMS >= c.rangeStart && startMS < c.rangeEnd {
		if x := c.index(tf); x != nil && c.headKnown(x, startMS) {
			if start, _, ok := c.byOrd(x, c.startsBefore(x, startMS)+n); ok {
				return start
			}
		}
	}
	return c.FirstBar(tfMS, startMS) + int64(n)*tfMS
}

// BarOpen returns the time the bar of tfMS labelled start begins to trade. It is the label itself for intraday
// bars and around the clock. A daily or longer bar on a session calendar is labelled with a local midnight, and
// it opens with the first bar-forming session of its first trading day, which is the evening before when that
// day has a night session. Source rows of the bar start at or after the result.
func (c *Calendar) BarOpen(tfMS, start int64) int64 {
	if _, ok := c.session(tfMS); !ok || tfMS < msDay {
		return start
	}
	end := c.BarEnd(tfMS, start)
	prevEnd := c.BarEnd(tfMS, c.PrevBar(tfMS, start))
	if prevEnd >= end {
		return start
	}
	if open, ok := c.NextOpen(prevEnd - 1); ok && open < end {
		return min(open, start)
	}
	return start
}

// ClosesAt reports whether a bar of tfMS ends exactly at ts. Around the clock that is every multiple of the
// timeframe on its epoch grid. On a session calendar it is the real end of a bar: a session end for a bar cut
// short by a break or a close, the last close of the day for a daily bar.
func (c *Calendar) ClosesAt(tfMS, ts int64) bool {
	if _, ok := c.session(tfMS); !ok {
		return epochAlign(tfMS, ts) == ts
	}
	next := c.Align(tfMS, ts)
	return c.BarEnd(tfMS, c.PrevBar(tfMS, next)) == ts
}

// TradingDayAt returns the first open and the last close of bar-forming trading of the trading day ts falls
// in: any instant from that open to that close, breaks included (the close itself belongs to the day). ok is
// false outside trading days, outside the loaded range and on an always-open calendar, which has no open or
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

// SinceOpen returns the wall-clock time in ms from the open of the trading day of ts to ts ("N minutes after
// the open" is SinceOpen >= N*60000). ok is false when ts is not inside a trading day, see TradingDayAt.
func (c *Calendar) SinceOpen(ts int64) (int64, bool) {
	open, _, ok := c.TradingDayAt(ts)
	if !ok {
		return 0, false
	}
	return ts - open, true
}

// ToClose returns the wall-clock time in ms from ts to the last close of the trading day of ts, which is the
// early close on a half day ("N minutes before the close" is ToClose <= N*60000). ok is false when ts is not
// inside a trading day, see TradingDayAt.
func (c *Calendar) ToClose(ts int64) (int64, bool) {
	_, closeMS, ok := c.TradingDayAt(ts)
	if !ok {
		return 0, false
	}
	return closeMS - ts, true
}
