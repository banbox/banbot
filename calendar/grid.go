package calendar

// Grid is a calendar bound to one timeframe: the single API for mapping timestamps onto bars. Bind it once
// where the timeframe is known (a feeder, a series loader) and call it per bar; the bound index is resolved at
// Bind, so calls do no map or lock lookup. A Grid is a small value, safe to copy and to use concurrently.
//
// All timestamps and the timeframe are UTC milliseconds. A bar is named by its label: the start of its first
// trading time, or for a daily or longer bar on a session calendar the local midnight of its first trading
// day.
//
// On FullDay, and on a nil calendar, which stands for FullDay, every method is inlined epoch arithmetic. On a
// session calendar the methods follow the trading sessions inside Range. Where the calendar cannot answer (a
// timestamp outside Range, a timeframe that is not a whole number of seconds, a week or month that is not
// completely covered) the label methods (Align, BarEnd, Next, Prev, Count, Back, Ahead, Slot) fall back to the
// fixed-length epoch grid instead of failing, so a missing calendar extension degrades to the plain behaviour.
// Code that must know whether an answer is exact uses Bucket, NextBucket, PrevBucket, Between, Expected and
// StartOf, which report ok.
type Grid struct {
	c    *Calendar // nil on the around-the-clock path
	x    *tfIndex  // bucket numbering; nil without a session calendar or for an unsupported timeframe
	ms   int64
	off  int64 // epoch alignment origin
	secs int   // ms/1000 when the session path applies, else 0
}

// Bind returns the grid of c for a timeframe of tfMS milliseconds, building the timeframe's bucket numbering
// on first use. A nil calendar is FullDay.
func (c *Calendar) Bind(tfMS int64) Grid {
	g := Grid{ms: tfMS, off: epochOrigin(tfMS)}
	if c == nil || c.full {
		return g
	}
	g.c = c
	if tfMS >= 1000 && tfMS%1000 == 0 {
		g.secs = int(tfMS / 1000)
		g.x = c.index(g.secs)
	}
	return g
}

// TF returns the bound timeframe in milliseconds.
func (g Grid) TF() int64 { return g.ms }

// Calendar returns the bound calendar; FullDay when the grid was bound to a nil calendar.
func (g Grid) Calendar() *Calendar {
	if g.c == nil {
		return FullDay
	}
	return g.c
}

// epochOrigin returns the alignment origin (ms) of a timeframe on the 24x7 calendar: 1970-01-01, except that
// a multiple of 3 days starts at 1970-01-02 and, failing that, a multiple of 7 days at Monday 1970-01-05.
func epochOrigin(tfMS int64) int64 {
	if tfMS >= 3*msDay {
		if tfMS%(3*msDay) == 0 {
			return msDay
		}
		if tfMS%(7*msDay) == 0 {
			return 4 * msDay
		}
	}
	return 0
}

// epochAlign floors ts to the fixed-length epoch grid of the timeframe.
func (g Grid) epochAlign(ts int64) int64 {
	if g.ms <= 0 {
		return ts
	}
	r := (ts - g.off) % g.ms
	if r < 0 {
		r += g.ms
	}
	return ts - r
}

// Align returns the start of the first bar that is not closed at ts: the bar holding ts, or the next one when
// ts is outside trading time. Every bar that starts before the result has ended at or before ts, so it is the
// exclusive upper bound, by bar start, of the bars that are complete at ts, and the label of the bar that is
// forming. The label of a daily or longer bar is the local midnight of its first trading day, which can be
// later than ts during a night session.
func (g Grid) Align(ts int64) int64 {
	if g.secs == 0 {
		return g.epochAlign(ts)
	}
	if start, _, ok := g.bucket(ts); ok {
		return start
	}
	c := g.c
	if g.x != nil && ts >= c.rangeStart && ts < c.rangeEnd {
		ord, _ := c.locate(g.x, ts)
		if start, _, ok := c.byOrd(g.x, ord); ok {
			return start
		}
	}
	return g.epochAlign(ts)
}

// BarEnd returns the end of the bar labelled start: the real end of its last trading time. A label the calendar
// does not know ends one fixed timeframe later.
func (g Grid) BarEnd(start int64) int64 {
	if g.secs != 0 {
		return g.barEndSess(start)
	}
	return start + g.ms
}

func (g Grid) barEndSess(start int64) int64 {
	if s, end, ok := g.bucket(start); ok && s == start {
		return end
	}
	return start + g.ms
}

// Next returns the label of the bar that follows the one labelled start.
func (g Grid) Next(start int64) int64 {
	if g.secs != 0 {
		return g.nextSess(start)
	}
	return start + g.ms
}

func (g Grid) nextSess(start int64) int64 {
	if next, _, ok := g.NextBucket(start); ok && next > start {
		return next
	}
	return start + g.ms
}

// Prev returns the label of the bar that precedes the one labelled start.
func (g Grid) Prev(start int64) int64 {
	if g.secs != 0 {
		if s, ok := g.startOf(g.BarEnd(start), 2); ok && s < start {
			return s
		}
	}
	return start - g.ms
}

// Count returns the number of bars whose label is in [startMS, endMS): Expected, with the fixed-length count
// as the fallback.
func (g Grid) Count(startMS, endMS int64) int {
	if endMS <= startMS || g.ms <= 0 {
		return 0
	}
	if g.secs != 0 {
		if n, ok := g.expected(startMS, endMS); ok {
			return n
		}
	}
	first := g.epochAlign(startMS)
	if first < startMS {
		first += g.ms
	}
	if first >= endMS {
		return 0
	}
	return int((endMS-first-1)/g.ms) + 1
}

// Back returns the label of the bar n bars before the bar that is open at endMS, so that n complete bars lie
// between the result and endMS: StartOf, the warm-up back-calculation, with n fixed-length timeframes before
// the aligned end as the fallback.
func (g Grid) Back(endMS int64, n int) int64 {
	if n < 0 {
		n = 0
	}
	if g.secs != 0 {
		if start, ok := g.startOf(endMS, n); ok {
			return start
		}
	}
	return g.epochAlign(endMS) - int64(n)*g.ms
}

// First returns the label of the first bar that starts at or after ts.
func (g Grid) First(ts int64) int64 {
	start := g.Align(ts)
	if start < ts {
		// The bar holding ts began before it. (A daily or longer bar is labelled by a midnight that can be later
		// than its first trading time, so an earlier label always means an earlier beginning.)
		return g.Next(start)
	}
	return start
}

// Ahead returns the label of the bar n bars after the first bar that starts at or after startMS: the
// exclusive end, by label, of n bars beginning there. The fallback is n fixed-length timeframes.
func (g Grid) Ahead(startMS int64, n int) int64 {
	if n < 0 {
		n = 0
	}
	if c := g.c; g.secs != 0 && g.x != nil && startMS >= c.rangeStart && startMS < c.rangeEnd && c.headKnown(g.x, startMS) {
		if start, _, ok := c.byOrd(g.x, c.startsBefore(g.x, startMS)+n); ok {
			return start
		}
	}
	return g.First(startMS) + int64(n)*g.ms
}

// Open returns the time the bar labelled start begins to trade. It is the label itself for intraday bars and
// around the clock. A daily or longer bar on a session calendar is labelled with a local midnight, and it opens
// with the first bar-forming session of its first trading day, which is the evening before when that day has a
// night session. Source rows of the bar start at or after the result.
func (g Grid) Open(start int64) int64 {
	if g.secs == 0 || g.ms < msDay {
		return start
	}
	end := g.BarEnd(start)
	prevEnd := g.BarEnd(g.Prev(start))
	if prevEnd >= end {
		return start
	}
	if open, ok := g.c.NextOpen(prevEnd - 1); ok && open < end {
		return min(open, start)
	}
	return start
}

// ClosesAt reports whether a bar ends exactly at ts. Around the clock that is every multiple of the timeframe
// on its epoch grid. On a session calendar it is the real end of a bar: a session end for a bar cut short by a
// break or a close, the last close of the day for a daily bar.
func (g Grid) ClosesAt(ts int64) bool {
	if g.secs == 0 {
		return g.epochAlign(ts) == ts
	}
	return g.BarEnd(g.Prev(g.Align(ts))) == ts
}

// Slot returns the bar that a source row starting at ts is aggregated into. shiftMS moves the row forward first
// (pre-fire: a bar is closed that much before its real end); it is ignored on a session calendar when the
// shifted instant falls outside trading time. A row outside trading time joins the bar that closes at that very
// instant when there is one (a closing print stamped with the session end), otherwise the first bar that is not
// closed yet (an opening auction stamped before the open).
func (g Grid) Slot(shiftMS, ts int64) (start, end int64) {
	if g.secs == 0 {
		start = g.epochAlign(ts + shiftMS)
		return start, start + g.ms
	}
	var ok bool
	if shiftMS != 0 {
		if start, end, ok = g.bucket(ts + shiftMS); ok {
			return start, end
		}
	}
	if start, end, ok = g.bucket(ts); ok {
		return start, end
	}
	c := g.c
	if g.x != nil && ts >= c.rangeStart && ts < c.rangeEnd {
		ord, _ := c.locate(g.x, ts)
		if start, end, ok = c.byOrd(g.x, ord-1); ok && end == ts {
			return start, end
		}
		if start, end, ok = c.byOrd(g.x, ord); ok {
			return start, end
		}
	}
	start = g.epochAlign(ts)
	return start, start + g.ms
}

// SlotDone reports whether the source row of the from grid that starts at subStart completes the bar labelled
// start: the row ends, after the pre-fire shift, at or past the end of the bar. from is bound to the same
// calendar.
func (g Grid) SlotDone(from Grid, shiftMS, subStart, start int64) bool {
	if g.secs == 0 {
		return g.epochAlign(subStart+from.ms+shiftMS) > start
	}
	return from.BarEnd(subStart)+shiftMS >= g.BarEnd(start)
}

// DayOf returns the trading day a bar labelled start belongs to as the time span of its bar-forming trading:
// the first open and the last close of that day. ok is false when the calendar does not know the bar or the
// timeframe is a day or longer.
func (g Grid) DayOf(start int64) (open, close int64, ok bool) {
	if g.secs == 0 || g.ms >= msDay {
		return 0, 0, false
	}
	c := g.c
	i := c.segAfter(start)
	if i >= len(c.segs) || start < c.segs[i].start {
		return 0, 0, false
	}
	d := c.segs[i].day
	return c.segs[c.daySeg[d]].start, c.dayEnd[d], true
}

// Bucket returns the bar that ts belongs to. ok is false when ts is in no bucket (the market is closed), when
// ts is outside Range, when the bucket's calendar period is not fully covered, or when the timeframe is not
// supported (not a whole number of seconds, or a day or more that is not a multiple of a day).
//
// Intraday (below a day): buckets are anchored at the first bar-forming session open of the trading day and
// are one timeframe of trading time long, so breaks and the gap between a night session and the day session are
// skipped. The last bucket of a trading day is cut at the day's end. start is the instant its first trading
// millisecond begins and end the instant its last one ends. ok is false outside bar-forming sessions.
//
// One day or more: start is the local midnight of the bucket's first trading day and end is the end of the
// last bar-forming session of its last trading day. A bucket holds ts from its first bar-forming session (or
// its start, if earlier) up to end, so start can be later than ts when the trading day begins with a night
// session on an earlier calendar day. Trading days are grouped per tfUnit: N weeks are Monday-based calendar
// weeks, N months are calendar months (3 = quarters, 12 = years), N days are runs of N trading days counted
// from the first trading day of each year.
//
// FullDay: fixed-length epoch-aligned buckets for every timeframe.
func (g Grid) Bucket(ts int64) (start, end int64, ok bool) {
	if g.secs != 0 {
		return g.bucket(ts)
	}
	if g.c != nil || g.ms <= 0 {
		return 0, 0, false
	}
	start = g.epochAlign(ts)
	return start, start + g.ms, true
}

func (g Grid) bucket(ts int64) (start, end int64, ok bool) {
	c := g.c
	i := c.segAfter(ts)
	if i >= len(c.segs) {
		return 0, 0, false
	}
	s := &c.segs[i]
	if g.secs < secsDay {
		if ts < s.start {
			return 0, 0, false
		}
		tf := g.ms
		off := int64(s.cum) + ts - s.start
		bs := off - off%tf
		be := min(bs+tf, int64(s.total))
		j := i
		for int64(c.segs[j].cum) > bs {
			j--
		}
		start = c.segs[j].start + bs - int64(c.segs[j].cum)
		j = i
		for int64(c.segs[j].cum)+c.segs[j].end-c.segs[j].start < be {
			j++
		}
		return start, c.segs[j].start + be - int64(c.segs[j].cum), true
	}
	if g.secs == secsDay {
		if !c.inDay(i, ts) {
			return 0, 0, false
		}
		return c.dayMid[s.day], c.dayEnd[s.day], true
	}
	x := g.x
	if x == nil {
		return 0, 0, false
	}
	d := s.day
	ord := x.ord[d]
	if !c.inDay(i, ts) && (d == 0 || x.ord[d-1] != ord) {
		return 0, 0, false
	}
	return c.byOrd(x, int(ord))
}

// NextBucket returns the first bucket that begins after ts: the one after the bucket holding ts, or the first
// one ahead when ts is in none. Feeding a bucket's start back in walks the buckets forward.
func (g Grid) NextBucket(ts int64) (start, end int64, ok bool) {
	if g.c == nil {
		if g.ms <= 0 {
			return 0, 0, false
		}
		return g.byOrd(floorDiv(ts-g.off, g.ms) + 1)
	}
	c := g.c
	if g.x == nil || ts < c.rangeStart {
		return 0, 0, false
	}
	ord, inside := c.locate(g.x, ts)
	if inside {
		ord++
	}
	return c.byOrd(g.x, ord)
}

// PrevBucket returns the last bucket that ended at or before ts.
func (g Grid) PrevBucket(ts int64) (start, end int64, ok bool) {
	if g.c == nil {
		if g.ms <= 0 {
			return 0, 0, false
		}
		return g.byOrd(floorDiv(ts-g.off, g.ms) - 1)
	}
	c := g.c
	if g.x == nil || ts > c.rangeEnd {
		return 0, 0, false
	}
	ord, _ := c.locate(g.x, ts)
	return c.byOrd(g.x, ord-1)
}

// byOrd returns bucket number ord on the epoch grid.
func (g Grid) byOrd(ord int64) (start, end int64, ok bool) {
	start = ord*g.ms + g.off
	return start, start + g.ms, true
}

// Between returns the number of complete buckets inside [startMS, endMS]: those with start >= startMS and
// end <= endMS. ok is false when the timeframe is unsupported or the answer depends on time outside Range (or,
// for week/month/multi-day timeframes, on a calendar period that is not fully covered).
func (g Grid) Between(startMS, endMS int64) (n int, ok bool) {
	if g.c == nil {
		if g.ms <= 0 {
			return 0, false
		}
		s := ceilDiv(startMS-g.off, g.ms)
		e := floorDiv(endMS-g.off, g.ms)
		return int(max(e-s, 0)), true
	}
	c, x := g.c, g.x
	if x == nil || startMS < c.rangeStart || endMS > c.rangeEnd {
		return 0, false
	}
	if startMS > endMS {
		return 0, true
	}
	if !c.headKnown(x, startMS) || !c.tailKnown(x, endMS) {
		return 0, false
	}
	e, _ := c.locate(x, endMS)
	return max(e-c.startsBefore(x, startMS), 0), true
}

// Expected returns the number of buckets whose start is in [startMS, endMS): the bars a gap-free series stored
// by bucket start has in that range. Time outside bar-forming sessions contributes nothing, so comparing it
// with the stored count detects holes without flagging breaks, nights, weekends or holidays. ok is as for
// Between.
func (g Grid) Expected(startMS, endMS int64) (n int, ok bool) {
	if g.c == nil {
		if g.ms <= 0 {
			return 0, false
		}
		s := ceilDiv(startMS-g.off, g.ms)
		e := ceilDiv(endMS-g.off, g.ms)
		return int(max(e-s, 0)), true
	}
	return g.expected(startMS, endMS)
}

func (g Grid) expected(startMS, endMS int64) (n int, ok bool) {
	c, x := g.c, g.x
	if x == nil || startMS < c.rangeStart || endMS > c.rangeEnd {
		return 0, false
	}
	if startMS >= endMS {
		return 0, true
	}
	if !c.headKnown(x, startMS) {
		return 0, false
	}
	return c.startsBefore(x, endMS) - c.startsBefore(x, startMS), true
}

// StartOf returns the start of the bucket n complete bars before endMS, so that Between(start, endMS) == n. It
// is the back-calculation for warm-up. ok is false when n < 0, when the calendar does not reach back that far,
// or as for Between.
func (g Grid) StartOf(endMS int64, n int) (start int64, ok bool) {
	if n < 0 || g.ms <= 0 {
		return 0, false
	}
	if g.c == nil {
		start, _, _ = g.byOrd(floorDiv(endMS-g.off, g.ms) - int64(n))
		return start, true
	}
	return g.startOf(endMS, n)
}

func (g Grid) startOf(endMS int64, n int) (start int64, ok bool) {
	c, x := g.c, g.x
	if n < 0 || x == nil || endMS < c.rangeStart || endMS > c.rangeEnd || !c.tailKnown(x, endMS) {
		return 0, false
	}
	e, _ := c.locate(x, endMS)
	start, _, ok = c.byOrd(x, e-n)
	return start, ok
}
