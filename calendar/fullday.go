package calendar

import "math"

// FullDay is the built-in 24x7 calendar. Every operation is plain epoch arithmetic without allocation, and
// buckets are identical to epoch-floor alignment: origin 1970-01-01, except that timeframes that are a multiple
// of 3 days start at 1970-01-02 and, failing that, multiples of 7 days start at Monday 1970-01-05. Timeframes of
// a day or more are fixed-length here (1M = 30 days), unlike session calendars. Trading days are UTC dates.
var FullDay = &Calendar{full: true, tz: "UTC"}

// FullDayID is the registry id under which every Registry holds FullDay.
const FullDayID = "24x7"

// fullOrigin returns the alignment origin (ms) of a timeframe on the 24x7 calendar.
func fullOrigin(tfSecs int) int64 {
	if tfSecs >= 3*secsDay {
		if tfSecs%(3*secsDay) == 0 {
			return msDay
		}
		if tfSecs%secsWeek == 0 {
			return 4 * msDay
		}
	}
	return 0
}

func fullBucket(tfSecs int, ts int64) (start, end int64, ok bool) {
	if tfSecs <= 0 {
		return 0, 0, false
	}
	tf := int64(tfSecs) * 1000
	if tfSecs < 3*secsDay {
		r := ts % tf
		if r < 0 {
			r += tf
		}
		return ts - r, ts - r + tf, true
	}
	off := fullOrigin(tfSecs)
	r := (ts - off) % tf
	if r < 0 {
		r += tf
	}
	return ts - r, ts - r + tf, true
}

// fullCounts returns the number of buckets that start before ts and the number that end at or before ts,
// both relative to the alignment origin.
func fullCounts(tfSecs int, ts int64) (startBefore, ended int64) {
	tf := int64(tfSecs) * 1000
	off := fullOrigin(tfSecs)
	return ceilDiv(ts-off, tf), floorDiv(ts-off, tf)
}

func fullByOrd(tfSecs int, ord int64) (start, end int64, ok bool) {
	tf := int64(tfSecs) * 1000
	start = ord*tf + fullOrigin(tfSecs)
	return start, start + tf, true
}

func fullSession(ts int64) Session {
	start := floorDiv(ts, msDay) * msDay
	return Session{Kind: KindRegular, Start: start, End: start + msDay}
}

func fullRange() (int64, int64) {
	return math.MinInt64, math.MaxInt64
}
