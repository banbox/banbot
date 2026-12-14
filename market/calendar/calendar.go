// Package calendar holds trading calendars and maps timestamps to bars ("buckets") of any timeframe.
//
// A Calendar is an ordered list of trading days, each with its concrete sessions in UTC milliseconds, plus the
// time zone trading dates are expressed in. It is immutable after New and safe for concurrent use. Lookups use a
// precomputed index and do not allocate. FullDay is the built-in 24x7 calendar, whose operations are plain epoch
// arithmetic.
//
// The package depends on the standard library only; callers convert vendor calendars into Day values.
package calendar

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Session kinds.
const (
	KindPre      = "pre"       // pre-market continuous trading
	KindOpenAuc  = "open_auc"  // opening call auction
	KindRegular  = "regular"   // regular continuous trading
	KindCloseAuc = "close_auc" // closing call auction
	KindPost     = "post"      // after-hours
	KindNight    = "night"     // night session; belongs to the trading day it is listed under
)

var kindBits = map[string]uint8{
	KindPre: 1, KindOpenAuc: 2, KindRegular: 4, KindCloseAuc: 8, KindPost: 16, KindNight: 32,
}

// Session is one continuous trading interval, [Start, End) in UTC milliseconds.
type Session struct {
	Kind  string
	Start int64
	End   int64
}

// Day is one trading day. Date is the trading date as YYYYMMDD in the calendar's time zone. A night session
// that starts on an earlier calendar day is listed under the trading day it belongs to.
type Day struct {
	Date     int32
	Sessions []Session
	HalfDay  bool
}

// Options tune New. The zero value is the default.
type Options struct {
	// BarKinds are the session kinds that form bars: only time inside them is trading time for Bucket, IsOpen,
	// NextOpen and PrevClose. Default: regular and night.
	BarKinds []string
	// From and To (YYYYMMDD, inclusive) declare the dates the day list is complete for: every date in it that
	// is not listed is a non-trading day. Default: the first and the last listed day. Week, month and multi-day
	// buckets are only reported when the whole calendar period they depend on is covered.
	From, To int32
	// HolidaysUnknown marks a day list expanded from recurring session templates: holidays and half days are
	// not known, so some listed days did not trade (see Calendar.HolidaysKnown).
	HolidaysUnknown bool
}

// seg is a maximal run of bar-forming trading time of one trading day.
type seg struct {
	start, end int64
	cum        int32 // trading ms of the day before this seg
	total      int32 // trading ms of the whole day
	day        int32
}

type span struct {
	Session
	day int32
}

// Calendar is an immutable trading calendar. The zero value is not usable; build one with New or
// NewFromTemplates, or use FullDay.
type Calendar struct {
	full  bool
	guess bool // trading days come from templates: holidays unknown
	tz    string
	loc   *time.Location

	days    []Day
	dayMid  []int64 // local midnight of the trading date
	dayEnd  []int64 // end of the last bar-forming session
	daySeg  []int32 // first seg of each day, len(days)+1
	dayZ    []int32 // epoch day of the trading date
	segs    []seg
	spans   []span // every session of every kind, in time order
	hint    []int32
	hintOrg int64

	rangeStart, rangeEnd int64
	covFrom, covTo       int // epoch days

	mu  sync.Mutex
	idx atomic.Pointer[[]*tfIndex]
}

const hintGrid = msDay

// New builds a calendar from trading days in ascending date order and an IANA time zone name.
//
// It rejects input it could not answer for correctly: unknown kinds, empty or overlapping sessions, sessions out
// of day order, a day without bar-forming sessions, and a day whose local midnight is earlier than the end of
// the previous day's last bar-forming session.
func New(days []Day, tz string, opt *Options) (*Calendar, error) {
	if len(days) == 0 {
		return nil, fmt.Errorf("calendar: no trading days")
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return nil, fmt.Errorf("calendar: time zone %q: %w", tz, err)
	}
	if opt == nil {
		opt = &Options{}
	}
	barMask := kindBits[KindRegular] | kindBits[KindNight]
	if len(opt.BarKinds) > 0 {
		barMask = 0
		for _, k := range opt.BarKinds {
			bit, ok := kindBits[k]
			if !ok {
				return nil, fmt.Errorf("calendar: unknown session kind %q", k)
			}
			barMask |= bit
		}
	}
	n := len(days)
	c := &Calendar{
		tz: tz, loc: loc, guess: opt.HolidaysUnknown,
		days:   make([]Day, n),
		dayMid: make([]int64, n),
		dayEnd: make([]int64, n),
		daySeg: make([]int32, n+1),
		dayZ:   make([]int32, n),
	}
	var lastEnd int64 // end of the latest session of any kind
	for i, d := range days {
		y, m, dd, ok := splitDate(d.Date)
		if !ok {
			return nil, fmt.Errorf("calendar: invalid date %d", d.Date)
		}
		if i > 0 && d.Date <= days[i-1].Date {
			return nil, fmt.Errorf("calendar: day %d is not after %d", d.Date, days[i-1].Date)
		}
		c.dayZ[i] = int32(epochDay(y, m, dd))
		c.dayMid[i] = time.Date(y, time.Month(m), dd, 0, 0, 0, 0, loc).UnixMilli()
		ss := slices.Clone(d.Sessions)
		slices.SortStableFunc(ss, func(a, b Session) int {
			switch {
			case a.Start < b.Start:
				return -1
			case a.Start > b.Start:
				return 1
			}
			return 0
		})
		c.days[i] = Day{Date: d.Date, Sessions: ss, HalfDay: d.HalfDay}
		c.daySeg[i] = int32(len(c.segs))
		var cum int64
		for _, s := range ss {
			bit, ok := kindBits[s.Kind]
			if !ok {
				return nil, fmt.Errorf("calendar: day %d: unknown session kind %q", d.Date, s.Kind)
			}
			if s.End <= s.Start {
				return nil, fmt.Errorf("calendar: day %d: empty %s session", d.Date, s.Kind)
			}
			if len(c.spans) > 0 && s.Start < lastEnd {
				return nil, fmt.Errorf("calendar: day %d: %s session overlaps an earlier session", d.Date, s.Kind)
			}
			lastEnd = s.End
			c.spans = append(c.spans, span{Session: s, day: int32(i)})
			if bit&barMask == 0 {
				continue
			}
			if k := len(c.segs) - 1; k >= int(c.daySeg[i]) && c.segs[k].end == s.Start {
				c.segs[k].end = s.End
			} else {
				c.segs = append(c.segs, seg{start: s.Start, end: s.End, cum: int32(cum), day: int32(i)})
			}
			cum += s.End - s.Start
		}
		first := int(c.daySeg[i])
		if first == len(c.segs) {
			return nil, fmt.Errorf("calendar: day %d has no bar-forming session", d.Date)
		}
		if cum > 7*msDay {
			return nil, fmt.Errorf("calendar: day %d has more than a week of trading time", d.Date)
		}
		for k := first; k < len(c.segs); k++ {
			c.segs[k].total = int32(cum)
		}
		c.dayEnd[i] = c.segs[len(c.segs)-1].end
		if i > 0 && c.dayMid[i] < c.dayEnd[i-1] {
			return nil, fmt.Errorf("calendar: day %d starts before the sessions of day %d end", d.Date, days[i-1].Date)
		}
	}
	c.daySeg[n] = int32(len(c.segs))

	c.covFrom, c.covTo = int(c.dayZ[0]), int(c.dayZ[n-1])
	if opt.From != 0 {
		if _, _, _, ok := splitDate(opt.From); !ok || opt.From > days[0].Date {
			return nil, fmt.Errorf("calendar: invalid coverage start %d", opt.From)
		}
		c.covFrom = epochDayOf(opt.From)
	}
	if opt.To != 0 {
		if _, _, _, ok := splitDate(opt.To); !ok || opt.To < days[n-1].Date {
			return nil, fmt.Errorf("calendar: invalid coverage end %d", opt.To)
		}
		c.covTo = epochDayOf(opt.To)
	}
	c.rangeStart = min(c.midnight(c.covFrom), c.spans[0].Start)
	c.rangeEnd = max(c.midnight(c.covTo), lastEnd)

	c.hintOrg = c.segs[0].start
	last := c.segs[len(c.segs)-1].end
	c.hint = make([]int32, (last-1-c.hintOrg)/hintGrid+1)
	k := 0
	for g := range c.hint {
		t := c.hintOrg + int64(g)*hintGrid
		for c.segs[k].end <= t {
			k++
		}
		c.hint[g] = int32(k)
	}
	// The common day-level timeframes are indexed up front so that their first lookup does not allocate.
	for _, tf := range []int{secsDay, secsWeek, secsMonth} {
		c.index(tf)
	}
	return c, nil
}

func (c *Calendar) midnight(z int) int64 {
	y, m, d := civil(z)
	return time.Date(y, time.Month(m), d, 0, 0, 0, 0, c.loc).UnixMilli()
}

// segAfter returns the index of the first seg that ends after ts, len(c.segs) when there is none.
func (c *Calendar) segAfter(ts int64) int {
	d := ts - c.hintOrg
	if d < 0 {
		return 0
	}
	g := d / hintGrid
	if g >= int64(len(c.hint)) {
		return len(c.segs)
	}
	i := int(c.hint[g])
	for i < len(c.segs) && c.segs[i].end <= ts {
		i++
	}
	return i
}

// spanAfter returns the index of the first session of any kind that ends after ts.
func (c *Calendar) spanAfter(ts int64) int {
	lo, hi := 0, len(c.spans)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if c.spans[m].End <= ts {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo
}

// Zone returns the IANA name of the time zone trading dates are expressed in ("UTC" for FullDay).
func (c *Calendar) Zone() string {
	return c.tz
}

// Is24x7 reports whether c is the always-open calendar.
func (c *Calendar) Is24x7() bool {
	return c.full
}

// Range returns the time span [start, end) in UTC ms the calendar knows about. Outside it every lookup reports
// ok=false. FullDay is unbounded: it returns the minimum and maximum int64.
func (c *Calendar) Range() (start, end int64) {
	if c.full {
		return fullRange()
	}
	return c.rangeStart, c.rangeEnd
}

// Covers reports whether ts is inside Range, i.e. whether ok=false for ts means "closed" rather than "unknown".
func (c *Calendar) Covers(ts int64) bool {
	return c.full || (ts >= c.rangeStart && ts < c.rangeEnd)
}

// TradingDay returns the trading date (YYYYMMDD) ts belongs to. A trading day spans from its first session of
// any kind, or its local midnight if that is earlier, to the end of its last session; ok is false between
// trading days and outside Range. On FullDay it is the UTC date.
func (c *Calendar) TradingDay(ts int64) (date int32, ok bool) {
	if c.full {
		return dateOfEpochDay(int(floorDiv(ts, msDay))), true
	}
	i := c.spanAfter(ts)
	if i >= len(c.spans) {
		return 0, false
	}
	s := &c.spans[i]
	if ts >= s.Start || ts >= c.dayMid[s.day] || (i > 0 && c.spans[i-1].day == s.day) {
		return c.days[s.day].Date, true
	}
	return 0, false
}

// Day returns the trading day of a date (YYYYMMDD); ok is false when it is not a listed trading day. The
// Sessions slice is shared and must not be modified. On FullDay every date is a trading day with one session.
func (c *Calendar) Day(date int32) (Day, bool) {
	if c.full {
		if _, _, _, ok := splitDate(date); !ok {
			return Day{}, false
		}
		start := int64(epochDayOf(date)) * msDay
		return Day{Date: date, Sessions: []Session{{Kind: KindRegular, Start: start, End: start + msDay}}}, true
	}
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
		return c.days[lo], true
	}
	return Day{}, false
}

// Days returns the listed trading days with from <= Date <= to, in order. The result shares memory with the
// calendar and must not be modified. FullDay returns nil.
func (c *Calendar) Days(from, to int32) []Day {
	lo, _ := slices.BinarySearchFunc(c.days, from, func(d Day, t int32) int { return int(d.Date) - int(t) })
	hi, found := slices.BinarySearchFunc(c.days, to, func(d Day, t int32) int { return int(d.Date) - int(t) })
	if found {
		hi++
	}
	if lo >= hi {
		return nil
	}
	return c.days[lo:hi:hi]
}

// SessionAt returns the session of any kind that contains ts.
func (c *Calendar) SessionAt(ts int64) (Session, bool) {
	if c.full {
		return fullSession(ts), true
	}
	i := c.spanAfter(ts)
	if i >= len(c.spans) || ts < c.spans[i].Start {
		return Session{}, false
	}
	return c.spans[i].Session, true
}

// IsOpen reports whether ts is inside a bar-forming session.
func (c *Calendar) IsOpen(ts int64) bool {
	if c.full {
		return true
	}
	i := c.segAfter(ts)
	return i < len(c.segs) && ts >= c.segs[i].start
}

// NextOpen returns the first time after ts at which bar-forming trading starts (the open of a day or the end
// of a break). ok is false when there is none inside Range; FullDay never opens.
func (c *Calendar) NextOpen(ts int64) (int64, bool) {
	if c.full || ts < c.rangeStart {
		return 0, false
	}
	i := c.segAfter(ts)
	if i < len(c.segs) && c.segs[i].start <= ts {
		i++
	}
	if i >= len(c.segs) {
		return 0, false
	}
	return c.segs[i].start, true
}

// PrevClose returns the last time at or before ts at which bar-forming trading stopped (the close of a day or
// the start of a break). ok is false when there is none inside Range; FullDay never closes.
func (c *Calendar) PrevClose(ts int64) (int64, bool) {
	if c.full || ts > c.rangeEnd {
		return 0, false
	}
	i := c.segAfter(ts) - 1
	if i < 0 {
		return 0, false
	}
	return c.segs[i].end, true
}
