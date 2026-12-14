package fcore

import (
	"math"
	"testing"
	"time"

	"github.com/banbox/banbot/market/calendar"
)

func clockCal(t *testing.T, tz string, sessions []calendar.Template, holidays ...int32) *calendar.Calendar {
	t.Helper()
	spec := calendar.TemplateSpec{TZ: tz, From: 20240101, To: 20241231, Holidays: holidays, Sessions: sessions}
	days, err := calendar.ExpandTemplates(spec)
	if err != nil {
		t.Fatal(err)
	}
	cal, err := calendar.New(days, tz, &calendar.Options{From: 20240101, To: 20241231})
	if err != nil {
		t.Fatal(err)
	}
	return cal
}

func TestGridClockEpoch(t *testing.T) {
	c := EpochClock(3600000, 0)
	if c.Session() || !c.IsGrid(7200000) || c.IsGrid(7200001) || c.IsGrid(0) || c.IsGrid(-3600000) {
		t.Fatal("epoch grid")
	}
	if got := c.Next(7200000); got != 10800000 {
		t.Fatalf("next=%d", got)
	}
	if got, ok := c.Floor(7300000); !ok || got != 7200000 {
		t.Fatalf("floor=%d", got)
	}
	anchored := EpochClock(3600000, 1800000) // a run that starts at :30
	if !anchored.IsGrid(1800000+3600000) || anchored.IsGrid(3600000) || anchored.Next(0) != 1800000 {
		t.Fatal("anchored grid")
	}
	if CalendarClock(3600000, nil).Session() || CalendarClock(3600000, calendar.FullDay).Session() {
		t.Fatal("an around-the-clock calendar is the epoch grid")
	}
}

// The session grid is the bar ends the calendar's Grid reports: walking Next visits every bar end once, IsGrid says
// yes only there, Floor and Back agree. Shanghai (no DST) and New York (DST on 2024-03-10).
func TestGridClockSessionIsTheCalendarBarEnds(t *testing.T) {
	cn := clockCal(t, "Asia/Shanghai", []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 690}, {Kind: calendar.KindRegular, Start: 780, End: 900}}, 20240209, 20240212)
	us := clockCal(t, "America/New_York", []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 960}}, 20240219)
	for _, tc := range []struct {
		name string
		cal  *calendar.Calendar
		ms   int64
	}{
		{"cn-1d", cn, 86400000},
		{"cn-1h", cn, 3600000},
		{"cn-1w", cn, 7 * 86400000},
		{"us-1d", us, 86400000},
		{"us-1h", us, 3600000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := CalendarClock(tc.ms, tc.cal)
			if !clock.Session() || clock.Calendar() != tc.cal {
				t.Fatal("not a session clock")
			}
			grid := tc.cal.Bind(tc.ms)
			lo, hi := tc.cal.Range()
			label := grid.First(lo)
			at := int64(0)
			for n := 0; n < 400; n++ {
				end := grid.BarEnd(label)
				if end > hi {
					break
				}
				if !clock.IsGrid(end) || clock.IsGrid(end+1) || clock.IsGrid(end-1) {
					t.Fatalf("bar %d: IsGrid at %d", n, end)
				}
				if floor, ok := clock.Floor(end + 1); end+1 < hi && (!ok || floor != end) {
					t.Fatalf("floor(end+1)=%d ok=%v want %d", floor, ok, end)
				}
				if n > 0 {
					if next := clock.Next(at); next != end {
						t.Fatalf("Next(%d)=%d want %d", at, next, end)
					}
					if next := clock.Next(end - 1); next != end {
						t.Fatalf("Next(end-1)=%d want %d", next, end)
					}
				}
				at, label = end, grid.Next(label)
			}
			if far := clock.Next(math.MaxInt64 - 5); far != math.MaxInt64 {
				t.Fatalf("beyond the calendar: %d", far)
			}
			if clock.IsGrid(time.Date(2030, 1, 2, 7, 0, 0, 0, time.UTC).UnixMilli()) {
				t.Fatal("a time outside the calendar's range is not a grid time")
			}
		})
	}
}

// New York closes at 16:00 local: 21:00 UTC before the DST change of 2024-03-10 and 20:00 UTC after it.
func TestGridClockFollowsDST(t *testing.T) {
	us := clockCal(t, "America/New_York", []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 960}})
	clock := CalendarClock(86400000, us)
	for text, want := range map[string]bool{"2024-03-08 21:00": true, "2024-03-08 20:00": false, "2024-03-11 20:00": true, "2024-03-11 21:00": false} {
		at, _ := time.ParseInLocation("2006-01-02 15:04", text, time.UTC)
		if got := clock.IsGrid(at.UnixMilli()); got != want {
			t.Fatalf("IsGrid(%s)=%v want %v", text, got, want)
		}
	}
}

// A Shanghai daily bar is labelled with the local midnight (16:00 UTC of the day before) and ends at 15:00 local.
func TestGridClockDailyLabelIsNotTheGrid(t *testing.T) {
	cn := clockCal(t, "Asia/Shanghai", []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 690}, {Kind: calendar.KindRegular, Start: 780, End: 900}})
	clock := CalendarClock(86400000, cn)
	ms := func(text string) int64 {
		at, err := time.ParseInLocation("2006-01-02 15:04", text, time.UTC)
		if err != nil {
			t.Fatal(err)
		}
		return at.UnixMilli()
	}
	if !clock.IsGrid(ms("2024-01-02 07:00")) || clock.IsGrid(ms("2024-01-01 16:00")) || clock.IsGrid(ms("2024-01-02 00:00")) || clock.IsGrid(ms("2024-01-02 16:00")) {
		t.Fatal("a daily decision is the 15:00 Shanghai close (07:00 UTC), not the label (16:00 UTC) or a UTC midnight")
	}
	if next := clock.Next(ms("2024-01-02 07:00")); next != ms("2024-01-03 07:00") {
		t.Fatalf("next=%s", time.UnixMilli(next).UTC())
	}
	// the weekend: Friday's close is followed by Monday's
	if next := clock.Next(ms("2024-01-05 07:00")); next != ms("2024-01-08 07:00") {
		t.Fatalf("next after Friday=%s", time.UnixMilli(next).UTC())
	}
}
