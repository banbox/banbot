package orm_test

import (
	"testing"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
)

// Hole detection and the expected-bar counts of sranges follow the calendar: closed time is never a hole, a
// missing bar in a session is one, and a calendar whose holidays are unknown tolerates a whole missing day.
func TestBarHolesAndExpectedCountsFollowCalendar(t *testing.T) {
	const tz = "Asia/Shanghai"
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	known := ormtest.TestAShareCalendar(t, 20240101, 20241231, 20240404, 20240405)
	start, end := at("2024-04-01 00:00"), at("2024-04-10 00:00")
	times := func(cal *calendar.Calendar, skip func(int64) bool) []int64 {
		var out []int64
		for _, bar := range ormtest.TestCalBars(cal, ormtest.TestMinMS, start, end) {
			if skip == nil || !skip(bar.Time) {
				out = append(out, bar.Time)
			}
		}
		return out
	}
	// 04-01..03, 04-08, 04-09: five trading days.
	if got := known.Bind(ormtest.TestMinMS).Count(start, end); got != 5*240 {
		t.Fatalf("expected 1m bars = %d, want %d", got, 5*240)
	}
	if got := known.Bind(ormtest.TestHourMS).Count(start, end); got != 5*4 {
		t.Fatalf("expected 1h bars = %d, want 20", got)
	}
	if got := known.Bind(ormtest.TestDayMS).Count(start, end); got != 5 {
		t.Fatalf("expected 1d bars = %d, want 5", got)
	}
	if holes := orm.BarHoles(known, times(known, nil), ormtest.TestMinMS, start, end); len(holes) != 0 {
		t.Fatalf("a complete series has holes across lunch, nights, the weekend and the holiday: %+v", holes)
	}
	// 10 minutes missing inside a session.
	gapStart, gapStop := at("2024-04-02 10:00"), at("2024-04-02 10:10")
	inSession := func(ts int64) bool { return ts >= gapStart && ts < gapStop }
	holes := orm.BarHoles(known, times(known, inSession), ormtest.TestMinMS, start, end)
	if len(holes) != 1 || holes[0].Start != gapStart || holes[0].Stop != gapStop {
		t.Fatalf("in-session hole = %+v, want [%d, %d)", holes, gapStart, gapStop)
	}
	if got := orm.MissingBars(known, ormtest.TestMinMS, gapStart, gapStop); got != 10 {
		t.Fatalf("missing bars in the hole = %d, want 10", got)
	}
	// The afternoon and the next morning missing: one hole from 13:00, counted without the night.
	gapStart, gapStop = at("2024-04-02 13:00"), at("2024-04-03 11:30")
	holes = orm.BarHoles(known, times(known, inSession2(gapStart, gapStop)), ormtest.TestMinMS, start, end)
	if len(holes) != 1 || holes[0].Start != gapStart || holes[0].Stop != at("2024-04-03 13:00") {
		t.Fatalf("hole across a night = %+v", holes)
	}
	if got := orm.MissingBars(known, ormtest.TestMinMS, holes[0].Start, holes[0].Stop); got != 120+120 {
		t.Fatalf("missing bars across a night = %d, want 240", got)
	}
	// A whole day missing on a provider calendar is a hole...
	day := func(ts int64) bool { return ts >= at("2024-04-08 00:00") && ts < at("2024-04-09 00:00") }
	if holes = orm.BarHoles(known, times(known, day), ormtest.TestMinMS, start, end); len(holes) != 1 {
		t.Fatalf("a missing trading day of a provider calendar is a hole: %+v", holes)
	}
	// ...but not on a template calendar, which does not know the holidays (04-04 and 04-05 are listed there).
	template := ormtest.TestTemplateCalendar(t, calendar.TemplateSpec{
		TZ: tz, From: 20240101, To: 20241231,
		Sessions: []calendar.Template{
			{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60},
		},
	}, false)
	if template.HolidaysKnown() || template.Bind(ormtest.TestDayMS).Count(start, end) != 7 {
		t.Fatalf("template calendar: holidays known=%v days=%d", template.HolidaysKnown(), template.Bind(ormtest.TestDayMS).Count(start, end))
	}
	if holes = orm.BarHoles(template, times(known, nil), ormtest.TestMinMS, start, end); len(holes) != 0 {
		t.Fatalf("unlisted holidays are holes on a template calendar: %+v", holes)
	}
	if holes = orm.BarHoles(template, []int64{at("2024-04-01 00:00"), at("2024-04-08 00:00")}, ormtest.TestDayMS, start, end); len(holes) != 0 {
		t.Fatalf("missing daily bars are holes on a template calendar: %+v", holes)
	}
	if got := orm.MissingBars(template, ormtest.TestMinMS, at("2024-04-04 00:00"), at("2024-04-08 00:00")); got != 0 {
		t.Fatalf("whole missing days count %d missing bars on a template calendar", got)
	}
	// An in-session hole is still a hole there.
	gapStart, gapStop = at("2024-04-02 10:00"), at("2024-04-02 10:10")
	holes = orm.BarHoles(template, times(known, inSession2(gapStart, gapStop)), ormtest.TestMinMS, start, end)
	if len(holes) != 1 || holes[0].Start != gapStart || holes[0].Stop != gapStop {
		t.Fatalf("in-session hole on a template calendar = %+v", holes)
	}
	// Around the clock every step is expected.
	if got := orm.MissingBars(nil, ormtest.TestMinMS, start, start+90*ormtest.TestMinMS); got != 90 {
		t.Fatalf("round-the-clock missing bars = %d", got)
	}
}

func inSession2(start, stop int64) func(int64) bool {
	return func(ts int64) bool { return ts >= start && ts < stop }
}
