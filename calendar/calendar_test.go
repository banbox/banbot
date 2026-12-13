package calendar

import (
	"math/rand"
	"sync"
	"testing"
	"time"
)

func TestLunchBreakBuckets(t *testing.T) {
	c := aShare(t)
	checkBuckets(t, c, tzSH, []bucketCase{
		{h1, "2024-02-05 09:30", "2024-02-05 09:30", "2024-02-05 10:30"},
		{h1, "2024-02-05 10:29:59", "2024-02-05 09:30", "2024-02-05 10:30"},
		{h1, "2024-02-05 10:30", "2024-02-05 10:30", "2024-02-05 11:30"},
		{h1, "2024-02-05 11:29:59", "2024-02-05 10:30", "2024-02-05 11:30"},
		{h1, "2024-02-05 11:30", "", ""},
		{h1, "2024-02-05 12:00", "", ""},
		{h1, "2024-02-05 13:00", "2024-02-05 13:00", "2024-02-05 14:00"},
		{h1, "2024-02-05 14:00", "2024-02-05 14:00", "2024-02-05 15:00"},
		{h1, "2024-02-05 14:59:59", "2024-02-05 14:00", "2024-02-05 15:00"},
		{h1, "2024-02-05 15:00", "", ""},
		{h1, "2024-02-05 09:29:59", "", ""},
		{h1, "2024-02-03 10:00", "", ""}, // Saturday
		{h1, "2024-02-09 10:00", "", ""}, // holiday
		{m30, "2024-02-05 11:10", "2024-02-05 11:00", "2024-02-05 11:30"},
		{m30, "2024-02-05 13:10", "2024-02-05 13:00", "2024-02-05 13:30"},
		{m1, "2024-02-05 13:00:30", "2024-02-05 13:00", "2024-02-05 13:01"},
		{h2, "2024-02-05 11:00", "2024-02-05 09:30", "2024-02-05 11:30"},
		{h2, "2024-02-05 13:00", "2024-02-05 13:00", "2024-02-05 15:00"},
		{h4, "2024-02-05 14:00", "2024-02-05 09:30", "2024-02-05 15:00"},
		// 90m: the second bucket spans the lunch break, the third is cut at the close
		{5400, "2024-02-05 10:59", "2024-02-05 09:30", "2024-02-05 11:00"},
		{5400, "2024-02-05 11:00", "2024-02-05 11:00", "2024-02-05 14:00"},
		{5400, "2024-02-05 13:59", "2024-02-05 11:00", "2024-02-05 14:00"},
		{5400, "2024-02-05 14:00", "2024-02-05 14:00", "2024-02-05 15:00"},
		// 12h exceeds the trading day: one bucket per day
		{12 * h1, "2024-02-05 13:30", "2024-02-05 09:30", "2024-02-05 15:00"},
		// daily: from local midnight to the close, including the lunch break
		{d1, "2024-02-05 00:00", "2024-02-05 00:00", "2024-02-05 15:00"},
		{d1, "2024-02-05 08:00", "2024-02-05 00:00", "2024-02-05 15:00"},
		{d1, "2024-02-05 12:00", "2024-02-05 00:00", "2024-02-05 15:00"},
		{d1, "2024-02-05 14:59:59", "2024-02-05 00:00", "2024-02-05 15:00"},
		{d1, "2024-02-05 15:00", "", ""},
		{d1, "2024-02-04 23:59:59", "", ""},
		{d1, "2024-02-09 10:00", "", ""},
		// invalid timeframes
		{0, "2024-02-05 10:00", "", ""},
		{-60, "2024-02-05 10:00", "", ""},
		{36 * h1, "2024-02-05 10:00", "", ""},
	})
}

func TestWeekMonthAcrossHolidays(t *testing.T) {
	c := aShare(t)
	checkBuckets(t, c, tzSH, []bucketCase{
		// Feb 9 (Fri) is a holiday: the week ends on Thursday
		{w1, "2024-02-06 10:00", "2024-02-05 00:00", "2024-02-08 15:00"},
		{w1, "2024-02-06 20:00", "2024-02-05 00:00", "2024-02-08 15:00"}, // overnight inside the week
		{w1, "2024-02-08 15:00", "", ""},
		{w1, "2024-02-13 10:00", "", ""}, // a week without trading days
		{w1, "2024-02-19 00:00", "2024-02-19 00:00", "2024-02-23 15:00"},
		// Jan 1 (Mon) is a holiday: the week and the month start on Tuesday
		{w1, "2024-01-03 10:00", "2024-01-02 00:00", "2024-01-05 15:00"},
		{mo1, "2024-01-15 10:00", "2024-01-02 00:00", "2024-01-31 15:00"},
		{mo1, "2024-02-13 10:00", "2024-02-01 00:00", "2024-02-29 15:00"}, // holiday inside the month
		{mo1, "2024-10-08 09:30", "2024-10-08 00:00", "2024-10-31 15:00"},
		{mo1, "2024-10-05 09:30", "", ""}, // before the first trading day of October
		// 2w buckets are pairs of calendar weeks counted from Monday 1970-01-05, as on the 24x7 calendar:
		// Feb 5 + Feb 12 (no trading), then Feb 19 + Feb 26
		{2 * w1, "2024-02-06 10:00", "2024-02-05 00:00", "2024-02-08 15:00"},
		{2 * w1, "2024-02-27 10:00", "2024-02-19 00:00", "2024-03-01 15:00"},
		{3 * mo1, "2024-02-06 10:00", "2024-01-02 00:00", "2024-03-29 15:00"},
		{secsYear, "2024-06-06 10:00", "2024-01-02 00:00", "2024-12-31 15:00"},
		// N trading days, counted from the first trading day of the year
		{2 * d1, "2024-01-02 10:00", "2024-01-02 00:00", "2024-01-03 15:00"},
		{2 * d1, "2024-01-03 10:00", "2024-01-02 00:00", "2024-01-03 15:00"},
		{2 * d1, "2024-01-02 20:00", "2024-01-02 00:00", "2024-01-03 15:00"},
		{2 * d1, "2024-01-03 20:00", "", ""},
		{2 * d1, "2024-01-04 10:00", "2024-01-04 00:00", "2024-01-05 15:00"},
		{3 * d1, "2024-01-08 10:00", "2024-01-05 00:00", "2024-01-09 15:00"}, // spans a weekend
	})
	s, e, ok := c.Bind(secMS(w1)).NextBucket(at(tzSH, "2024-02-05 00:00"))
	if !ok || s != at(tzSH, "2024-02-19 00:00") || e != at(tzSH, "2024-02-23 15:00") {
		t.Errorf("NextBucket(1w) skipped-week = %s..%s %v", show(tzSH, s), show(tzSH, e), ok)
	}
	s, e, ok = c.Bind(secMS(w1)).PrevBucket(at(tzSH, "2024-02-19 00:00"))
	if !ok || s != at(tzSH, "2024-02-05 00:00") || e != at(tzSH, "2024-02-08 15:00") {
		t.Errorf("PrevBucket(1w) = %s..%s %v", show(tzSH, s), show(tzSH, e), ok)
	}
	n, ok := c.Bind(secMS(d1)).Between(at(tzSH, "2024-02-05 00:00"), at(tzSH, "2024-02-20 00:00"))
	if !ok || n != 5 { // Feb 5-8 and Feb 19
		t.Errorf("BarsBetween(1d) = %d %v, want 5", n, ok)
	}
	n, ok = c.Bind(secMS(w1)).Between(at(tzSH, "2024-02-01 00:00"), at(tzSH, "2024-03-01 00:00"))
	if !ok || n != 2 { // the weeks of Feb 5 and Feb 19; the week of Feb 26 ends after the range
		t.Errorf("BarsBetween(1w) = %d %v, want 2", n, ok)
	}
	n, ok = c.Bind(secMS(mo1)).Between(at(tzSH, "2024-01-01 00:00"), at(tzSH, "2024-12-31 15:00"))
	if !ok || n != 12 {
		t.Errorf("BarsBetween(1M) = %d %v, want 12", n, ok)
	}
}

func TestSessionQueries(t *testing.T) {
	c := aShare(t)
	open, lunch, reopen, cls := at(tzSH, "2024-02-05 09:30"), at(tzSH, "2024-02-05 11:30"), at(tzSH, "2024-02-05 13:00"), at(tzSH, "2024-02-05 15:00")
	for _, tc := range []struct {
		ts   int64
		open bool
	}{{open - 1, false}, {open, true}, {lunch - 1, true}, {lunch, false}, {reopen - 1, false}, {reopen, true}, {cls - 1, true}, {cls, false}} {
		if got := c.IsOpen(tc.ts); got != tc.open {
			t.Errorf("IsOpen(%s) = %v", show(tzSH, tc.ts), got)
		}
		if _, ok := c.SessionAt(tc.ts); ok != tc.open {
			t.Errorf("SessionAt(%s) ok = %v", show(tzSH, tc.ts), ok)
		}
	}
	if s, ok := c.SessionAt(reopen); !ok || s.Kind != KindRegular || s.Start != reopen || s.End != cls {
		t.Errorf("SessionAt = %+v %v", s, ok)
	}
	next := func(ts, want int64) {
		t.Helper()
		if got, ok := c.NextOpen(ts); !ok || got != want {
			t.Errorf("NextOpen(%s) = %s %v, want %s", show(tzSH, ts), show(tzSH, got), ok, show(tzSH, want))
		}
	}
	prev := func(ts, want int64) {
		t.Helper()
		if got, ok := c.PrevClose(ts); !ok || got != want {
			t.Errorf("PrevClose(%s) = %s %v, want %s", show(tzSH, ts), show(tzSH, got), ok, show(tzSH, want))
		}
	}
	next(open-1, open)
	next(open, reopen) // at the open the market is open: the next open is after the break
	next(lunch, reopen)
	next(reopen, at(tzSH, "2024-02-06 09:30"))
	next(at(tzSH, "2024-02-08 15:00"), at(tzSH, "2024-02-19 09:30")) // across the holiday
	prev(cls, cls)
	prev(cls-1, lunch)
	prev(lunch, lunch)
	prev(open, at(tzSH, "2024-02-02 15:00"))
	prev(at(tzSH, "2024-02-15 12:00"), at(tzSH, "2024-02-08 15:00"))

	day := func(ts string, want int32) {
		t.Helper()
		got, ok := c.TradingDay(at(tzSH, ts))
		if got != want || ok != (want != 0) {
			t.Errorf("TradingDay(%s) = %d %v, want %d", ts, got, ok, want)
		}
	}
	day("2024-02-05 00:00", 20240205)
	day("2024-02-05 12:00", 20240205)
	day("2024-02-05 14:59", 20240205)
	day("2024-02-05 15:00", 0)
	day("2024-02-04 23:59", 0)
	day("2024-02-10 10:00", 0)

	d, ok := c.Day(20240205)
	if !ok || len(d.Sessions) != 2 || d.Sessions[0].Start != open || d.Sessions[1].End != cls || d.HalfDay {
		t.Errorf("Day = %+v %v", d, ok)
	}
	if _, ok := c.Day(20240209); ok {
		t.Error("holiday is listed as a trading day")
	}
	if got := c.Days(20240205, 20240219); len(got) != 5 || got[0].Date != 20240205 || got[4].Date != 20240219 {
		t.Errorf("Days = %+v", got)
	}
	if got := c.Days(20240210, 20240218); got != nil {
		t.Errorf("Days over a holiday = %+v", got)
	}
	if c.Zone() != tzSH || c.Is24x7() {
		t.Error("Zone/Is24x7")
	}
}

func TestHalfDay(t *testing.T) {
	c := hk(t)
	checkBuckets(t, c, tzHK, []bucketCase{
		{h1, "2024-12-23 11:45", "2024-12-23 11:30", "2024-12-23 13:30"}, // 30m before + 30m after lunch
		{h1, "2024-12-23 13:15", "2024-12-23 11:30", "2024-12-23 13:30"},
		{h1, "2024-12-23 15:45", "2024-12-23 15:30", "2024-12-23 16:00"}, // cut at the close
		{d1, "2024-12-23 10:00", "2024-12-23 00:00", "2024-12-23 16:00"},
		// half day: the afternoon session is gone
		{h1, "2024-12-24 11:45", "2024-12-24 11:30", "2024-12-24 12:00"},
		{h1, "2024-12-24 13:15", "", ""},
		{d1, "2024-12-24 10:00", "2024-12-24 00:00", "2024-12-24 12:00"},
		{d1, "2024-12-24 12:00", "", ""},
		{w1, "2024-12-24 10:00", "2024-12-23 00:00", "2024-12-27 16:00"},
	})
	if d, ok := c.Day(20241224); !ok || !d.HalfDay || len(d.Sessions) != 1 {
		t.Errorf("half day = %+v %v", d, ok)
	}
	if n, ok := c.Bind(secMS(h1)).Expected(at(tzHK, "2024-12-23 00:00"), at(tzHK, "2024-12-28 00:00")); !ok || n != 6+3+6 {
		t.Errorf("ExpectedBars(1h) = %d %v, want 15", n, ok)
	}
	if n, ok := c.Bind(secMS(d1)).Expected(at(tzHK, "2024-12-23 00:00"), at(tzHK, "2024-12-28 00:00")); !ok || n != 3 {
		t.Errorf("ExpectedBars(1d) = %d %v, want 3", n, ok)
	}
}

func utc(s string) int64 { return at("UTC", s) }

func TestDaylightSaving(t *testing.T) {
	c := us(t)
	// 2024-03-10 clocks spring forward, 2024-11-03 they fall back. Expected values are UTC.
	for _, tc := range []bucketCase{
		{h1, "2024-03-08 14:30", "2024-03-08 14:30", "2024-03-08 15:30"}, // EST: 09:30 = 14:30Z
		{h1, "2024-03-08 14:29", "", ""},
		{h1, "2024-03-08 20:45", "2024-03-08 20:30", "2024-03-08 21:00"}, // cut at 16:00 local
		{h1, "2024-03-08 21:00", "", ""},
		{h1, "2024-03-11 13:30", "2024-03-11 13:30", "2024-03-11 14:30"}, // EDT: 09:30 = 13:30Z
		{h1, "2024-03-11 14:30", "2024-03-11 14:30", "2024-03-11 15:30"},
		{h1, "2024-03-11 20:00", "", ""},
		{d1, "2024-03-08 15:00", "2024-03-08 05:00", "2024-03-08 21:00"},
		{d1, "2024-03-11 15:00", "2024-03-11 04:00", "2024-03-11 20:00"},
		{w1, "2024-03-08 15:00", "2024-03-04 05:00", "2024-03-08 21:00"},
		{w1, "2024-03-12 15:00", "2024-03-11 04:00", "2024-03-15 20:00"},
		{mo1, "2024-03-12 15:00", "2024-03-01 05:00", "2024-03-28 20:00"}, // Mar 29 is a holiday
		{h1, "2024-11-01 13:30", "2024-11-01 13:30", "2024-11-01 14:30"},
		{d1, "2024-11-01 15:00", "2024-11-01 04:00", "2024-11-01 20:00"},
		{h1, "2024-11-04 14:30", "2024-11-04 14:30", "2024-11-04 15:30"},
		{h1, "2024-11-04 13:30", "", ""},
		{d1, "2024-11-04 15:00", "2024-11-04 05:00", "2024-11-04 21:00"},
		{w1, "2024-11-04 15:00", "2024-11-04 05:00", "2024-11-08 21:00"},
		// holiday and the early close after it (13:00 local = 18:00Z)
		{d1, "2024-11-28 15:00", "", ""},
		{d1, "2024-11-29 15:00", "2024-11-29 05:00", "2024-11-29 18:00"},
		{h1, "2024-11-29 17:45", "2024-11-29 17:30", "2024-11-29 18:00"},
		{h1, "2024-11-29 18:00", "", ""},
	} {
		s, e, ok := c.Bind(secMS(tc.tf)).Bucket(utc(tc.ts))
		if tc.start == "" {
			if ok {
				t.Errorf("Bucket(%d, %s) ok, want closed", tc.tf, tc.ts)
			}
			continue
		}
		if !ok || s != utc(tc.start) || e != utc(tc.end) {
			t.Errorf("Bucket(%d, %s) = %s..%s %v, want %s..%s", tc.tf, tc.ts, show("UTC", s), show("UTC", e), ok, tc.start, tc.end)
		}
	}
	// 7 one-hour bars a day whatever the UTC offset
	for _, day := range []string{"2024-03-08", "2024-03-11", "2024-11-01", "2024-11-04"} {
		a := at(tzNY, day+" 00:00")
		if n, ok := c.Bind(secMS(h1)).Between(a, a+msDay); !ok || n != 7 {
			t.Errorf("BarsBetween(1h, %s) = %d %v", day, n, ok)
		}
	}
	// pre/post market are sessions but do not form bars by default
	pre := at(tzNY, "2024-03-11 05:00")
	if s, ok := c.SessionAt(pre); !ok || s.Kind != KindPre {
		t.Errorf("SessionAt(pre) = %+v %v", s, ok)
	}
	if c.IsOpen(pre) {
		t.Error("pre-market counted as open")
	}
	if d, ok := c.TradingDay(at(tzNY, "2024-03-11 19:00")); !ok || d != 20240311 {
		t.Errorf("TradingDay(post) = %d %v", d, ok)
	}
	if _, ok := c.TradingDay(at(tzNY, "2024-03-11 20:00")); ok {
		t.Error("TradingDay after post-market")
	}
	if d, ok := c.Day(20241129); !ok || !d.HalfDay || len(d.Sessions) != 2 {
		t.Errorf("early close day = %+v", d)
	}

	ext := mustTpl(t, usSpec, &Options{BarKinds: []string{KindPre, KindRegular, KindPost}})
	checkBuckets(t, ext, tzNY, []bucketCase{
		{h1, "2024-03-11 05:10", "2024-03-11 05:00", "2024-03-11 06:00"},
		{h1, "2024-03-11 09:40", "2024-03-11 09:00", "2024-03-11 10:00"}, // adjacent sessions merge
		{h1, "2024-03-11 19:59", "2024-03-11 19:00", "2024-03-11 20:00"},
		{d1, "2024-03-11 19:59", "2024-03-11 00:00", "2024-03-11 20:00"},
	})
	if got, ok := ext.NextOpen(at(tzNY, "2024-03-11 05:00")); !ok || got != at(tzNY, "2024-03-12 04:00") {
		t.Errorf("NextOpen with merged sessions = %s", show(tzNY, got))
	}
}

func TestNightSession(t *testing.T) {
	c := cnFut(t, 1380)
	checkBuckets(t, c, tzSH, []bucketCase{
		// Friday night belongs to Monday; trading time is counted across the gaps
		{h1, "2024-02-02 21:00", "2024-02-02 21:00", "2024-02-02 22:00"},
		{h1, "2024-02-02 22:59", "2024-02-02 22:00", "2024-02-02 23:00"},
		{h1, "2024-02-02 23:00", "", ""},
		{h1, "2024-02-05 09:00", "2024-02-05 09:00", "2024-02-05 10:00"},
		{h1, "2024-02-05 10:00", "2024-02-05 10:00", "2024-02-05 11:15"},
		{h1, "2024-02-05 10:20", "", ""},
		{h1, "2024-02-05 10:30", "2024-02-05 10:00", "2024-02-05 11:15"},
		{h1, "2024-02-05 11:15", "2024-02-05 11:15", "2024-02-05 14:15"},
		{h1, "2024-02-05 13:30", "2024-02-05 11:15", "2024-02-05 14:15"},
		{h1, "2024-02-05 14:15", "2024-02-05 14:15", "2024-02-05 15:00"},
		{h2, "2024-02-02 21:30", "2024-02-02 21:00", "2024-02-02 23:00"},
		{h2, "2024-02-05 09:00", "2024-02-05 09:00", "2024-02-05 11:15"},
		{h2, "2024-02-05 14:00", "2024-02-05 11:15", "2024-02-05 15:00"},
		{h4, "2024-02-05 09:00", "2024-02-02 21:00", "2024-02-05 11:15"}, // night + first 2h of the day
		{h4, "2024-02-05 11:15", "2024-02-05 11:15", "2024-02-05 15:00"},
		// daily: labelled at Monday midnight although it begins on Friday evening
		{d1, "2024-02-02 21:30", "2024-02-05 00:00", "2024-02-05 15:00"},
		{d1, "2024-02-03 10:00", "2024-02-05 00:00", "2024-02-05 15:00"},
		{d1, "2024-02-05 14:59", "2024-02-05 00:00", "2024-02-05 15:00"},
		{d1, "2024-02-02 20:59", "", ""},
		{d1, "2024-02-02 14:59", "2024-02-02 00:00", "2024-02-02 15:00"},
		{d1, "2024-02-05 21:00", "2024-02-06 00:00", "2024-02-06 15:00"},
		{w1, "2024-02-02 21:30", "2024-02-05 00:00", "2024-02-08 15:00"},
		{mo1, "2024-01-31 21:30", "2024-02-01 00:00", "2024-02-29 15:00"},
		// no night session on the eve of a holiday
		{h1, "2024-02-08 21:30", "", ""},
		{h1, "2024-02-19 09:00", "2024-02-19 09:00", "2024-02-19 10:00"},
		{d1, "2024-02-08 21:30", "", ""},
		{d1, "2024-02-19 00:00", "2024-02-19 00:00", "2024-02-19 15:00"},
	})
	for _, tc := range []struct {
		ts   string
		date int32
	}{{"2024-02-02 21:30", 20240205}, {"2024-02-03 12:00", 20240205}, {"2024-02-05 08:00", 20240205},
		{"2024-02-05 15:00", 0}, {"2024-02-05 21:00", 20240206}, {"2024-02-08 21:30", 0}} {
		if d, ok := c.TradingDay(at(tzSH, tc.ts)); d != tc.date || ok != (tc.date != 0) {
			t.Errorf("TradingDay(%s) = %d %v", tc.ts, d, ok)
		}
	}
	if d, _ := c.Day(20240219); len(d.Sessions) != 3 {
		t.Errorf("day after a holiday has a night session: %+v", d)
	}
	if d, _ := c.Day(20240205); len(d.Sessions) != 4 || d.Sessions[0].Kind != KindNight || d.Sessions[0].Start != at(tzSH, "2024-02-02 21:00") {
		t.Errorf("Monday sessions = %+v", d)
	}
	// 345 trading minutes a day. The daily bar counts too: its label (Monday 00:00) and its end are in range.
	a, b := at(tzSH, "2024-02-02 20:00"), at(tzSH, "2024-02-05 16:00")
	for tf, want := range map[int]int{m1: 345, m5: 69, h1: 6, d1: 1, 15 * m1: 23} {
		if n, ok := c.Bind(secMS(tf)).Between(a, b); !ok || n != want {
			t.Errorf("BarsBetween(%d) = %d %v, want %d", tf, n, ok, want)
		}
	}
	// by bucket start the Monday daily bar is in [Mon 00:00, Tue 00:00), not where its night session is
	if n, ok := c.Bind(secMS(d1)).Expected(at(tzSH, "2024-02-05 00:00"), at(tzSH, "2024-02-06 00:00")); !ok || n != 1 {
		t.Errorf("ExpectedBars(1d) = %d %v", n, ok)
	}
	if n, ok := c.Bind(secMS(d1)).Expected(a, at(tzSH, "2024-02-05 00:00")); !ok || n != 0 {
		t.Errorf("ExpectedBars(1d) before the label = %d %v", n, ok)
	}
	if s, ok := c.Bind(secMS(h1)).StartOf(at(tzSH, "2024-02-05 10:00"), 3); !ok || s != at(tzSH, "2024-02-02 21:00") {
		t.Errorf("StartOfBars = %s %v", show(tzSH, s), ok)
	}
	if s, ok := c.Bind(secMS(d1)).StartOf(at(tzSH, "2024-02-05 15:00"), 2); !ok || s != at(tzSH, "2024-02-02 00:00") {
		t.Errorf("StartOfBars(1d) = %s %v", show(tzSH, s), ok)
	}
}

func TestNightAcrossMidnight(t *testing.T) {
	c := cnFut(t, 1590) // 21:00-02:30
	checkBuckets(t, c, tzSH, []bucketCase{
		{h1, "2024-02-05 23:30", "2024-02-05 23:00", "2024-02-06 00:00"},
		{h1, "2024-02-06 00:00", "2024-02-06 00:00", "2024-02-06 01:00"},
		{h1, "2024-02-06 02:10", "2024-02-06 02:00", "2024-02-06 09:30"}, // 30m of night + 30m of day
		{h1, "2024-02-06 09:10", "2024-02-06 02:00", "2024-02-06 09:30"},
		{h1, "2024-02-06 02:30", "", ""},
		{h1, "2024-02-06 14:50", "2024-02-06 14:45", "2024-02-06 15:00"}, // 555 trading minutes: 15m left
		{h1, "2024-02-03 01:00", "2024-02-03 01:00", "2024-02-03 02:00"}, // Saturday morning, Monday's day
		{d1, "2024-02-06 01:00", "2024-02-06 00:00", "2024-02-06 15:00"},
		{d1, "2024-02-05 22:00", "2024-02-06 00:00", "2024-02-06 15:00"},
		{d1, "2024-02-03 01:00", "2024-02-05 00:00", "2024-02-05 15:00"},
		{d1, "2024-02-05 16:00", "", ""},
	})
	for _, tc := range []struct {
		ts   string
		date int32
	}{{"2024-02-06 01:00", 20240206}, {"2024-02-03 01:00", 20240205}, {"2024-02-05 23:00", 20240206}} {
		if d, ok := c.TradingDay(at(tzSH, tc.ts)); !ok || d != tc.date {
			t.Errorf("TradingDay(%s) = %d %v", tc.ts, d, ok)
		}
	}
	if n, ok := c.Bind(secMS(h1)).Between(at(tzSH, "2024-02-05 20:00"), at(tzSH, "2024-02-06 16:00")); !ok || n != 10 {
		t.Errorf("BarsBetween(1h) = %d %v, want 10", n, ok)
	}
}

func TestTemplateWeekdayMasks(t *testing.T) {
	const sun, sat = 1 << time.Sunday, 1 << time.Saturday
	// Saturday trading via an explicit mask, and a Sunday-evening session that belongs to Monday.
	days, err := ExpandTemplates(TemplateSpec{
		Sessions: []Template{
			{Kind: KindRegular, Days: weekdayMask | sat, Start: 600, End: 720},
			{Kind: KindNight, Days: sun, Start: 1200, End: 1440 + 240},
		},
		TZ: tzNY, From: 20240304, To: 20240312,
	})
	if err != nil {
		t.Fatal(err)
	}
	var dates []int32
	for _, d := range days {
		dates = append(dates, d.Date)
	}
	want := []int32{20240304, 20240305, 20240306, 20240307, 20240308, 20240309, 20240311, 20240312}
	if len(dates) != len(want) {
		t.Fatalf("dates = %v", dates)
	}
	for i := range want {
		if dates[i] != want[i] {
			t.Fatalf("dates = %v", dates)
		}
	}
	// The night session of Sunday 2024-03-10 crosses nothing special but starts after the DST switch:
	// 20:00 EDT = 00:00Z, 04:00 EDT = 08:00Z.
	mon := days[6]
	if len(mon.Sessions) != 2 || mon.Sessions[0].Kind != KindNight ||
		mon.Sessions[0].Start != utc("2024-03-11 00:00") || mon.Sessions[0].End != utc("2024-03-11 08:00") {
		t.Errorf("Monday = %+v", mon)
	}
	// The first Monday also gets the Sunday session that starts before the requested range.
	if len(days[0].Sessions) != 2 || days[0].Sessions[0].Start != utc("2024-03-04 01:00") {
		t.Errorf("first day = %+v", days[0])
	}
	if len(days[1].Sessions) != 1 {
		t.Errorf("Tuesday = %+v", days[1])
	}

	// NightAcrossHoliday keeps the pre-holiday night session.
	spec := TemplateSpec{
		Sessions: []Template{{Kind: KindNight, Start: 1260, End: 1380}, {Kind: KindRegular, Start: 540, End: 900}},
		TZ:       tzSH, From: 20240208, To: 20240219, Holidays: cnHolidays, NightAcrossHoliday: true,
	}
	days, err = ExpandTemplates(spec)
	if err != nil {
		t.Fatal(err)
	}
	last := days[len(days)-1]
	if last.Date != 20240219 || len(last.Sessions) != 2 || last.Sessions[0].Start != at(tzSH, "2024-02-08 21:00") {
		t.Errorf("NightAcrossHoliday: %+v", last)
	}

	for name, bad := range map[string]TemplateSpec{
		"zone":     {Sessions: spec.Sessions, TZ: "No/Where", From: 20240101, To: 20240131},
		"range":    {Sessions: spec.Sessions, TZ: tzSH, From: 20240201, To: 20240131},
		"date":     {Sessions: spec.Sessions, TZ: tzSH, From: 20240230, To: 20240331},
		"kind":     {Sessions: []Template{{Kind: "lunch", Start: 1, End: 2}}, TZ: tzSH, From: 20240101, To: 20240131},
		"minutes":  {Sessions: []Template{{Kind: KindRegular, Start: 600, End: 600}}, TZ: tzSH, From: 20240101, To: 20240131},
		"no day":   {Sessions: []Template{{Kind: KindNight, Start: 1260, End: 1380}}, TZ: tzSH, From: 20240101, To: 20240131},
		"holiday":  {Sessions: spec.Sessions, TZ: tzSH, From: 20240101, To: 20240131, Holidays: []int32{20241340}},
		"all shut": {Sessions: spec.Sessions, TZ: tzSH, From: 20240106, To: 20240107},
	} {
		if _, err := ExpandTemplates(bad); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestNewValidation(t *testing.T) {
	s := func(kind string, a, b string) Session {
		return Session{Kind: kind, Start: at(tzSH, a), End: at(tzSH, b)}
	}
	good := []Day{
		{Date: 20240205, Sessions: []Session{s(KindRegular, "2024-02-05 13:00", "2024-02-05 15:00"), s(KindRegular, "2024-02-05 09:30", "2024-02-05 11:30")}},
		{Date: 20240206, Sessions: []Session{s(KindRegular, "2024-02-06 09:30", "2024-02-06 15:00")}},
	}
	c, err := New(good, tzSH, nil)
	if err != nil {
		t.Fatal(err)
	}
	// sessions are sorted without touching the input
	if good[0].Sessions[0].Start != at(tzSH, "2024-02-05 13:00") {
		t.Error("input was modified")
	}
	if d, _ := c.Day(20240205); d.Sessions[0].Start != at(tzSH, "2024-02-05 09:30") {
		t.Error("sessions not sorted")
	}
	for name, tc := range map[string]struct {
		days []Day
		tz   string
		opt  *Options
	}{
		"empty":         {nil, tzSH, nil},
		"zone":          {good, "No/Where", nil},
		"bar kind":      {good, tzSH, &Options{BarKinds: []string{"lunch"}}},
		"order":         {[]Day{good[1], good[0]}, tzSH, nil},
		"dup":           {[]Day{good[0], good[0]}, tzSH, nil},
		"date":          {[]Day{{Date: 20240231, Sessions: good[0].Sessions}}, tzSH, nil},
		"kind":          {[]Day{{Date: 20240205, Sessions: []Session{s("lunch", "2024-02-05 09:30", "2024-02-05 11:30")}}}, tzSH, nil},
		"empty session": {[]Day{{Date: 20240205, Sessions: []Session{s(KindRegular, "2024-02-05 09:30", "2024-02-05 09:30")}}}, tzSH, nil},
		"overlap": {[]Day{{Date: 20240205, Sessions: []Session{
			s(KindRegular, "2024-02-05 09:30", "2024-02-05 11:30"), s(KindRegular, "2024-02-05 11:00", "2024-02-05 15:00")}}}, tzSH, nil},
		"overlap across days": {[]Day{good[0],
			{Date: 20240206, Sessions: []Session{s(KindRegular, "2024-02-05 14:00", "2024-02-06 15:00")}}}, tzSH, nil},
		"no bar session": {[]Day{{Date: 20240205, Sessions: []Session{s(KindPre, "2024-02-05 09:30", "2024-02-05 11:30")}}}, tzSH, nil},
		"no sessions":    {[]Day{{Date: 20240205}}, tzSH, nil},
		// a session labelled by its start date that runs past the next trading day's midnight
		"midnight": {[]Day{
			{Date: 20240205, Sessions: []Session{s(KindRegular, "2024-02-05 21:00", "2024-02-06 02:30")}},
			{Date: 20240206, Sessions: []Session{s(KindRegular, "2024-02-06 21:00", "2024-02-07 02:30")}}}, tzSH, nil},
		"coverage from": {good, tzSH, &Options{From: 20240206}},
		"coverage to":   {good, tzSH, &Options{To: 20240205}},
	} {
		if _, err := New(tc.days, tc.tz, tc.opt); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestRangeAndCoverage(t *testing.T) {
	c := aShare(t)
	rs, re := c.Range()
	if rs != at(tzSH, "2024-01-01 00:00") || re != at(tzSH, "2024-12-31 15:00") {
		t.Errorf("Range = %s..%s", show(tzSH, rs), show(tzSH, re))
	}
	if !c.Covers(rs) || c.Covers(rs-1) || c.Covers(re) || !c.Covers(re-1) {
		t.Error("Covers")
	}
	before, after := at(tzSH, "2023-12-29 10:00"), at(tzSH, "2025-01-02 10:00")
	for _, tf := range []int{m1, h1, d1, w1, mo1, 2 * d1} {
		for _, ts := range []int64{before, after, rs - 1, re} {
			if _, _, ok := c.Bind(secMS(tf)).Bucket(ts); ok {
				t.Errorf("Bucket(%d, %s) ok outside the range", tf, show(tzSH, ts))
			}
		}
		if _, ok := c.Bind(secMS(tf)).Between(before, rs+msDay); ok {
			t.Errorf("BarsBetween(%d) ok with a start before the range", tf)
		}
		if _, ok := c.Bind(secMS(tf)).Between(rs, after); ok {
			t.Errorf("BarsBetween(%d) ok with an end after the range", tf)
		}
		if _, ok := c.Bind(secMS(tf)).Expected(before, rs+msDay); ok {
			t.Errorf("ExpectedBars(%d) ok outside the range", tf)
		}
		if _, ok := c.Bind(secMS(tf)).StartOf(after, 1); ok {
			t.Errorf("StartOfBars(%d) ok outside the range", tf)
		}
		if _, ok := c.Bind(secMS(tf)).StartOf(at(tzSH, "2024-01-10 15:00"), 100000); ok {
			t.Errorf("StartOfBars(%d) ok reaching before the range", tf)
		}
		if _, _, ok := c.Bind(secMS(tf)).NextBucket(before); ok {
			t.Errorf("NextBucket(%d) ok from before the range", tf)
		}
		if _, _, ok := c.Bind(secMS(tf)).PrevBucket(after); ok {
			t.Errorf("PrevBucket(%d) ok from after the range", tf)
		}
		if _, _, ok := c.Bind(secMS(tf)).NextBucket(re - 1); ok {
			t.Errorf("NextBucket(%d) ok at the end of the range", tf)
		}
		if _, _, ok := c.Bind(secMS(tf)).PrevBucket(rs); ok {
			t.Errorf("PrevBucket(%d) ok at the start of the range", tf)
		}
	}
	for _, ts := range []int64{before, after} {
		if _, ok := c.TradingDay(ts); ok {
			t.Error("TradingDay ok outside the range")
		}
		if _, ok := c.SessionAt(ts); ok {
			t.Error("SessionAt ok outside the range")
		}
		if c.IsOpen(ts) {
			t.Error("IsOpen outside the range")
		}
	}
	if _, ok := c.NextOpen(before); ok {
		t.Error("NextOpen ok from before the range")
	}
	if _, ok := c.NextOpen(re); ok {
		t.Error("NextOpen ok past the last session")
	}
	if _, ok := c.PrevClose(after); ok {
		t.Error("PrevClose ok from after the range")
	}
	if _, ok := c.PrevClose(rs); ok {
		t.Error("PrevClose ok before the first session")
	}

	// Coverage that starts and ends mid-week / mid-month / mid-year: buckets whose calendar period is cut are
	// unknown, not guessed.
	part := mustTpl(t, TemplateSpec{
		Sessions: []Template{{Kind: KindRegular, Start: 570, End: 900}},
		TZ:       tzSH, From: 20240110, To: 20240320, // Wed .. Wed
	}, nil)
	checkBuckets(t, part, tzSH, []bucketCase{
		{w1, "2024-01-11 10:00", "", ""},
		{w1, "2024-01-15 10:00", "2024-01-15 00:00", "2024-01-19 15:00"},
		{w1, "2024-03-15 10:00", "2024-03-11 00:00", "2024-03-15 15:00"},
		{w1, "2024-03-19 10:00", "", ""},
		{mo1, "2024-01-15 10:00", "", ""},
		{mo1, "2024-02-15 10:00", "2024-02-01 00:00", "2024-02-29 15:00"},
		{mo1, "2024-03-15 10:00", "", ""},
		{2 * d1, "2024-02-15 10:00", "", ""}, // the count from the first trading day of the year is unknown
		{d1, "2024-01-10 10:00", "2024-01-10 00:00", "2024-01-10 15:00"},
		{h1, "2024-03-20 10:00", "2024-03-20 09:30", "2024-03-20 10:30"},
	})
	ok := func(tf int, a, b string, want int, wantOK bool) {
		t.Helper()
		n, ok := part.Bind(secMS(tf)).Between(at(tzSH, a), at(tzSH, b))
		if ok != wantOK || (ok && n != want) {
			t.Errorf("BarsBetween(%d, %s, %s) = %d %v, want %d %v", tf, a, b, n, ok, want, wantOK)
		}
	}
	ok(w1, "2024-01-10 00:00", "2024-02-01 00:00", 0, false) // could the first week start on the 10th? unknown
	ok(w1, "2024-01-13 00:00", "2024-02-01 00:00", 2, true)
	ok(w1, "2024-01-13 00:00", "2024-03-18 00:00", 9, true)
	ok(w1, "2024-01-13 00:00", "2024-03-18 15:00", 0, false) // the last week may end here
	ok(mo1, "2024-02-01 00:00", "2024-03-01 00:00", 1, true)
	ok(mo1, "2024-01-31 00:00", "2024-03-01 00:00", 0, false)
	ok(d1, "2024-01-10 00:00", "2024-03-20 15:00", 51, true)
	ok(2*d1, "2024-02-01 00:00", "2024-03-01 00:00", 0, false)
	if _, ok := part.Bind(secMS(w1)).StartOf(at(tzSH, "2024-02-01 00:00"), 3); ok {
		t.Error("StartOfBars into an uncovered week")
	}
	if s, ok := part.Bind(secMS(w1)).StartOf(at(tzSH, "2024-02-01 00:00"), 2); !ok || s != at(tzSH, "2024-01-15 00:00") {
		t.Errorf("StartOfBars(1w) = %s %v", show(tzSH, s), ok)
	}
	// a full year covered: multi-day buckets work and the last one of the year may be short
	if s, e, ok := aShare(t).Bind(secMS(5 * d1)).Bucket(at(tzSH, "2024-12-31 10:00")); !ok || e != at(tzSH, "2024-12-31 15:00") || s > e {
		t.Errorf("last 5d bucket = %s..%s %v", show(tzSH, s), show(tzSH, e), ok)
	}
}

// refAlign is the epoch alignment the 24x7 calendar must reproduce: seconds-based truncating division with the
// origins 1970-01-02 for multiples of 3 days and 1970-01-05 for other multiples of a week.
func refAlign(tsMS int64, tfSecs int) int64 {
	off := int64(0)
	for _, o := range [][2]int{{259200, 86400}, {604800, 345600}} {
		if tfSecs < o[0] {
			break
		}
		if tfSecs%o[0] == 0 {
			off = int64(o[1])
			break
		}
	}
	secs, tf := tsMS/1000, int64(tfSecs)
	if off == 0 {
		return secs / tf * tf * 1000
	}
	return ((secs-off)/tf*tf + off) * 1000
}

func TestFullDayMatchesEpochAlignment(t *testing.T) {
	c := FullDay
	rnd := rand.New(rand.NewSource(1))
	tfs := []int{m1, m5, 15 * m1, h1, h4, 8 * h1, d1, 2 * d1, 3 * d1, w1, 2 * w1, 3 * w1, mo1, 90 * d1, secsYear}
	base, span := utc("2017-01-01 00:00"), int64(12*365)*msDay
	for _, tf := range tfs {
		tfMS := int64(tf) * 1000
		for i := 0; i < 5000; i++ {
			ts := base + rnd.Int63n(span)
			if i%10 == 0 {
				ts = refAlign(ts, tf) // exact boundaries
			}
			s, e, ok := c.Bind(secMS(tf)).Bucket(ts)
			if want := refAlign(ts, tf); !ok || s != want || e != want+tfMS {
				t.Fatalf("Bucket(%d, %d) = %d..%d %v, want %d", tf, ts, s, e, ok, want)
			}
			ns, ne, _ := c.Bind(secMS(tf)).NextBucket(ts)
			ps, pe, _ := c.Bind(secMS(tf)).PrevBucket(ts)
			if ns != e || ne != e+tfMS || pe != s || ps != s-tfMS {
				t.Fatalf("Next/PrevBucket(%d, %d)", tf, ts)
			}
			end := ts + rnd.Int63n(100*tfMS)
			var want int
			for b := refAlign(ts+tfMS-1, tf); b+tfMS <= end; b += tfMS {
				want++
			}
			if n, ok := c.Bind(secMS(tf)).Between(ts, end); !ok || n != want {
				t.Fatalf("BarsBetween(%d, %d, %d) = %d, want %d", tf, ts, end, n, want)
			}
			want = 0
			for b := refAlign(ts+tfMS-1, tf); b < end; b += tfMS {
				want++
			}
			if n, ok := c.Bind(secMS(tf)).Expected(ts, end); !ok || n != want {
				t.Fatalf("ExpectedBars(%d, %d, %d) = %d, want %d", tf, ts, end, n, want)
			}
			k := rnd.Intn(500)
			st, ok := c.Bind(secMS(tf)).StartOf(end, k)
			if n, _ := c.Bind(secMS(tf)).Between(st, end); !ok || n != k || st != refAlign(end, tf)-int64(k)*tfMS {
				t.Fatalf("StartOfBars(%d, %d, %d) = %d", tf, end, k, st)
			}
		}
	}
	// weekly buckets start on Monday
	if s, _, _ := c.Bind(secMS(w1)).Bucket(utc("2024-02-07 12:00")); s != utc("2024-02-05 00:00") {
		t.Errorf("1w start = %s", show("UTC", s))
	}
	if s, e, _ := c.Bind(secMS(d1)).Bucket(utc("2024-02-07 12:00")); s != utc("2024-02-07 00:00") || e != utc("2024-02-08 00:00") {
		t.Errorf("1d = %s..%s", show("UTC", s), show("UTC", e))
	}
	ts := utc("2024-02-07 12:00")
	if d, ok := c.TradingDay(ts); !ok || d != 20240207 {
		t.Errorf("TradingDay = %d", d)
	}
	if s, ok := c.SessionAt(ts); !ok || s.Start != utc("2024-02-07 00:00") || s.End != utc("2024-02-08 00:00") {
		t.Errorf("SessionAt = %+v", s)
	}
	if d, ok := c.Day(20240207); !ok || len(d.Sessions) != 1 || d.Sessions[0].Start != utc("2024-02-07 00:00") {
		t.Errorf("Day = %+v", d)
	}
	if _, ok := c.Day(20240230); ok {
		t.Error("Day(invalid) ok")
	}
	if !c.IsOpen(ts) || !c.Is24x7() || !c.Covers(ts) || c.Zone() != "UTC" || c.Days(20240101, 20240131) != nil {
		t.Error("FullDay basics")
	}
	if _, ok := c.NextOpen(ts); ok {
		t.Error("FullDay NextOpen")
	}
	if _, ok := c.PrevClose(ts); ok {
		t.Error("FullDay PrevClose")
	}
	for _, tf := range []int{0, -1} {
		if _, _, ok := c.Bind(secMS(tf)).Bucket(ts); ok {
			t.Error("Bucket with a non-positive timeframe")
		}
		if _, ok := c.Bind(secMS(tf)).Between(ts, ts); ok {
			t.Error("BarsBetween with a non-positive timeframe")
		}
	}
}

// TestBucketInvariants walks every bucket of several calendars and timeframes and cross-checks all the
// operations against a brute-force enumeration.
func TestBucketInvariants(t *testing.T) {
	type fixture struct {
		name string
		cal  *Calendar
	}
	fixtures := []fixture{
		{"lunch", aShare(t)}, {"halfday", hk(t)}, {"dst", us(t)},
		{"dst-ext", mustTpl(t, usSpec, &Options{BarKinds: []string{KindPre, KindRegular, KindPost}})},
		{"night", cnFut(t, 1380)}, {"night-midnight", cnFut(t, 1590)},
	}
	tfs := []int{m5, 15 * m1, h1, 5400, h4, d1, 2 * d1, 3 * d1, w1, 2 * w1, mo1, 3 * mo1}
	rnd := rand.New(rand.NewSource(7))
	for _, f := range fixtures {
		c := f.cal
		rs, re := c.Range()
		for _, tf := range tfs {
			type bk struct{ s, e int64 }
			var all []bk
			// the first known bucket: periods cut by the start of the coverage are not reported
			var s, e int64
			ok := false
			for _, sg := range c.segs {
				if s, e, ok = c.Bind(secMS(tf)).Bucket(sg.start); ok {
					break
				}
			}
			for ok {
				if e <= s {
					t.Fatalf("%s tf=%d: empty bucket %d..%d", f.name, tf, s, e)
				}
				if n := len(all); n > 0 && (s < all[n-1].e || s <= all[n-1].s) {
					t.Fatalf("%s tf=%d: bucket %s overlaps the previous one", f.name, tf, show(c.Zone(), s))
				}
				all = append(all, bk{s, e})
				// the start and the last ms map back to the bucket
				for _, ts := range []int64{s, e - 1} {
					if s2, e2, ok2 := c.Bind(secMS(tf)).Bucket(ts); !ok2 || s2 != s || e2 != e {
						t.Fatalf("%s tf=%d: Bucket(%s) = %s..%s %v, want %s..%s", f.name, tf, show(c.Zone(), ts),
							show(c.Zone(), s2), show(c.Zone(), e2), ok2, show(c.Zone(), s), show(c.Zone(), e))
					}
				}
				s, e, ok = c.Bind(secMS(tf)).NextBucket(s)
			}
			if len(all) < 3 && f.name == "halfday" && tf > d1 {
				continue // a one-month calendar has too few complete week/month/multi-day periods
			}
			if len(all) < 3 {
				t.Fatalf("%s tf=%d: only %d buckets", f.name, tf, len(all))
			}
			if tf < d1 {
				// intraday buckets tile the trading time exactly
				var sum int64
				for i, b := range all {
					if !c.IsOpen(b.s) || !c.IsOpen(b.e-1) {
						t.Fatalf("%s tf=%d: bucket edge outside a session", f.name, tf)
					}
					if d := trading(c, b.s, b.e); d > int64(tf)*1000 || d <= 0 {
						t.Fatalf("%s tf=%d: bucket %d has %d trading ms", f.name, tf, i, d)
					}
					sum += trading(c, b.s, b.e)
				}
				if total := trading(c, rs, re); sum != total {
					t.Fatalf("%s tf=%d: buckets hold %d trading ms of %d", f.name, tf, sum, total)
				}
			}
			for i := 1; i < len(all); i++ {
				if ps, pe, ok := c.Bind(secMS(tf)).PrevBucket(all[i].s); !ok || ps != all[i-1].s || pe != all[i-1].e {
					t.Fatalf("%s tf=%d: PrevBucket of bucket %d", f.name, tf, i)
				}
			}
			lo, hi := all[0].s, all[len(all)-1].e
			for i := 0; i < 400; i++ {
				a := lo + rnd.Int63n(hi-lo)
				b := a + rnd.Int63n(hi-a+1)
				if i%4 == 0 { // exact boundaries
					a, b = all[rnd.Intn(len(all))].s, all[rnd.Intn(len(all))].e
				}
				var complete, starts int
				for _, k := range all {
					if k.s >= a && k.e <= b {
						complete++
					}
					if k.s >= a && k.s < b {
						starts++
					}
				}
				n, ok := c.Bind(secMS(tf)).Between(a, b)
				if ok && n != complete {
					t.Fatalf("%s tf=%d: BarsBetween(%s, %s) = %d, want %d", f.name, tf, show(c.Zone(), a), show(c.Zone(), b), n, complete)
				}
				if !ok && tf <= d1 {
					t.Fatalf("%s tf=%d: BarsBetween not ok inside the range", f.name, tf)
				}
				if n, ok := c.Bind(secMS(tf)).Expected(a, b); ok && n != starts {
					t.Fatalf("%s tf=%d: ExpectedBars(%s, %s) = %d, want %d", f.name, tf, show(c.Zone(), a), show(c.Zone(), b), n, starts)
				}
				if !ok || a > b {
					continue
				}
				k := rnd.Intn(complete + 1)
				st, ok := c.Bind(secMS(tf)).StartOf(b, k)
				if !ok && k == 0 {
					continue // the bucket after the last complete one may lie beyond the calendar
				}
				if !ok {
					t.Fatalf("%s tf=%d: StartOfBars(%s, %d) not ok", f.name, tf, show(c.Zone(), b), k)
				}
				if n, ok := c.Bind(secMS(tf)).Between(st, b); !ok || n != k {
					t.Fatalf("%s tf=%d: BarsBetween(StartOfBars(%s, %d)) = %d %v", f.name, tf, show(c.Zone(), b), k, n, ok)
				}
			}
			// every probe is either in exactly the enumerated bucket or in none
			for i := 0; i < 2000; i++ {
				ts := lo + rnd.Int63n(hi-lo)
				s, e, ok := c.Bind(secMS(tf)).Bucket(ts)
				if !ok {
					if tf < d1 && c.IsOpen(ts) {
						t.Fatalf("%s tf=%d: open at %s but no bucket", f.name, tf, show(c.Zone(), ts))
					}
					continue
				}
				j := 0
				for all[j].e <= ts {
					j++
				}
				if all[j].s != s || all[j].e != e || ts >= e {
					t.Fatalf("%s tf=%d: Bucket(%s) is not the enumerated one", f.name, tf, show(c.Zone(), ts))
				}
				if tf < d1 && (ts < s || !c.IsOpen(ts)) {
					t.Fatalf("%s tf=%d: Bucket ok outside a session at %s", f.name, tf, show(c.Zone(), ts))
				}
			}
		}
	}
}

// trading returns the bar-forming trading ms in [a, b).
func trading(c *Calendar, a, b int64) int64 {
	var sum int64
	for _, s := range c.segs {
		if lo, hi := max(a, s.start), min(b, s.end); hi > lo {
			sum += hi - lo
		}
	}
	return sum
}

func TestRegistry(t *testing.T) {
	r := NewRegistry()
	if c, ok := r.Get(FullDayID); !ok || c != FullDay {
		t.Fatal("FullDay is not registered")
	}
	a := aShare(t)
	if !r.Set("x", a) || r.Set("y", nil) || r.Set(FullDayID, a) {
		t.Fatal("Set")
	}
	if c, ok := r.Get("x"); !ok || c != a {
		t.Fatal("Get")
	}
	if _, ok := r.Get("y"); ok {
		t.Fatal("Get of a missing id")
	}
	if ids := r.IDs(); len(ids) != 2 || ids[0] != FullDayID || ids[1] != "x" {
		t.Fatalf("IDs = %v", ids)
	}
	r.Delete(FullDayID)
	r.Delete("nope")
	r.Delete("x")
	if _, ok := r.Get("x"); ok {
		t.Fatal("Delete")
	}
	if _, ok := r.Get(FullDayID); !ok {
		t.Fatal("FullDay was deleted")
	}
	// independent registries, concurrent readers and writers, lazily built timeframe indexes
	r2 := NewRegistry()
	if _, ok := r2.Get("x"); ok {
		t.Fatal("registries share state")
	}
	var wg sync.WaitGroup
	ts := at(tzSH, "2024-02-05 10:00")
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				r.Set("x", a)
				if c, ok := r.Get("x"); ok {
					tf := (i%20 + 1) * m1
					if n, ok := c.Bind(secMS(tf)).Between(ts, ts+msDay); !ok || n == 0 {
						t.Errorf("BarsBetween(%d) = %d %v", tf, n, ok)
					}
					c.Bind(secMS((i%5 + 2) * d1)).Bucket(ts)
				}
				if g == 0 {
					r.Delete("x")
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestNoAllocs(t *testing.T) {
	c := cnFut(t, 1590)
	ts := at(tzSH, "2024-06-12 10:40")
	// warm the lazily built indexes
	for _, tf := range []int{m5, h1, 3 * d1} {
		c.Bind(secMS(tf)).Between(ts, ts)
		c.Bind(secMS(tf)).Bucket(ts)
	}
	var sink int64
	for name, fn := range map[string]func(){
		"FullDay.Bucket":   func() { s, _, _ := FullDay.Bind(secMS(h1)).Bucket(ts); sink += s },
		"FullDay.Bars":     func() { n, _ := FullDay.Bind(secMS(w1)).Between(ts, ts+msDay*100); sink += int64(n) },
		"Bucket.5m":        func() { s, _, _ := c.Bind(secMS(m5)).Bucket(ts); sink += s },
		"Bucket.1h":        func() { s, _, _ := c.Bind(secMS(h1)).Bucket(ts); sink += s },
		"Bucket.1d":        func() { s, _, _ := c.Bind(secMS(d1)).Bucket(ts); sink += s },
		"Bucket.1w":        func() { s, _, _ := c.Bind(secMS(w1)).Bucket(ts); sink += s },
		"Bucket.1M":        func() { s, _, _ := c.Bind(secMS(mo1)).Bucket(ts); sink += s },
		"Bucket.3d":        func() { s, _, _ := c.Bind(secMS(3 * d1)).Bucket(ts); sink += s },
		"NextBucket":       func() { s, _, _ := c.Bind(secMS(h1)).NextBucket(ts); sink += s },
		"PrevBucket":       func() { s, _, _ := c.Bind(secMS(h1)).PrevBucket(ts); sink += s },
		"BarsBetween":      func() { n, _ := c.Bind(secMS(m5)).Between(ts, ts+30*msDay); sink += int64(n) },
		"ExpectedBars":     func() { n, _ := c.Bind(secMS(d1)).Expected(ts, ts+30*msDay); sink += int64(n) },
		"StartOfBars":      func() { s, _ := c.Bind(secMS(h1)).StartOf(ts, 300); sink += s },
		"TradingDay":       func() { d, _ := c.TradingDay(ts); sink += int64(d) },
		"SessionAt":        func() { s, _ := c.SessionAt(ts); sink += s.Start },
		"IsOpen":           func() { c.IsOpen(ts) },
		"NextOpen":         func() { s, _ := c.NextOpen(ts); sink += s },
		"PrevClose":        func() { s, _ := c.PrevClose(ts); sink += s },
		"Day":              func() { d, _ := c.Day(20240612); sink += int64(d.Date) },
		"FullDay.TradeDay": func() { d, _ := FullDay.TradingDay(ts); sink += int64(d) },
	} {
		if n := testing.AllocsPerRun(100, fn); n != 0 {
			t.Errorf("%s allocates %v times", name, n)
		}
	}
	_ = sink
}
