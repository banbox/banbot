package calendar

import "math"

// FullDay is the built-in 24x7 calendar. Every operation is plain epoch arithmetic without allocation, and
// buckets are identical to epoch-floor alignment: origin 1970-01-01, except that timeframes that are a multiple
// of 3 days start at 1970-01-02 and, failing that, multiples of 7 days start at Monday 1970-01-05. Timeframes of
// a day or more are fixed-length here (1M = 30 days), unlike session calendars. Trading days are UTC dates.
var FullDay = &Calendar{full: true, tz: "UTC"}

// FullDayID is the registry id under which every Registry holds FullDay.
const FullDayID = "24x7"

func fullSession(ts int64) Session {
	start := floorDiv(ts, msDay) * msDay
	return Session{Kind: KindRegular, Start: start, End: start + msDay}
}

func fullRange() (int64, int64) {
	return math.MinInt64, math.MaxInt64
}
