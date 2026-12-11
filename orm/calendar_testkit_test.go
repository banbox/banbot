package orm

import (
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
)

// testCalMS parses "2006-01-02 15:04" in tz to UTC milliseconds.
func testCalMS(t testing.TB, tz, text string) int64 {
	t.Helper()
	loc, err := time.LoadLocation(tz)
	if err != nil {
		t.Fatal(err)
	}
	at, err := time.ParseInLocation("2006-01-02 15:04", text, loc)
	if err != nil {
		t.Fatal(err)
	}
	return at.UnixMilli()
}

// testTemplateCalendar expands session templates into a calendar. known marks the holiday list as complete (a
// provider calendar); otherwise the calendar behaves like one from the template source.
func testTemplateCalendar(t testing.TB, spec calendar.TemplateSpec, known bool) *calendar.Calendar {
	t.Helper()
	days, err := calendar.ExpandTemplates(spec)
	if err != nil {
		t.Fatal(err)
	}
	cal, err := calendar.New(days, spec.TZ, &calendar.Options{From: spec.From, To: spec.To, HolidaysUnknown: !known})
	if err != nil {
		t.Fatal(err)
	}
	return cal
}

// testAShareCalendar is 09:30-11:30 + 13:00-15:00 Asia/Shanghai on weekdays.
func testAShareCalendar(t testing.TB, from, to int32, holidays ...int32) *calendar.Calendar {
	return testTemplateCalendar(t, calendar.TemplateSpec{
		TZ: "Asia/Shanghai", From: from, To: to, Holidays: holidays,
		Sessions: []calendar.Template{
			{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60},
		},
	}, true)
}

// testSessionsCalendar is a one-day UTC calendar on 1970-01-01 with the given [start, end) sessions in ms.
func testSessionsCalendar(t testing.TB, sessions ...[2]int64) *calendar.Calendar {
	t.Helper()
	day := calendar.Day{Date: 19700101}
	for _, s := range sessions {
		day.Sessions = append(day.Sessions, calendar.Session{Kind: calendar.KindRegular, Start: s[0], End: s[1]})
	}
	cal, err := calendar.New([]calendar.Day{day}, "UTC", nil)
	if err != nil {
		t.Fatal(err)
	}
	return cal
}

// testBindCalendar registers cal as id in the catalog and returns the published instrument bound to it.
func testBindCalendar(catalog *Catalog, ins *Instrument, id string, cal *calendar.Calendar) *Instrument {
	catalog.Calendars().Set(id, cal)
	ins.CalendarID = id
	catalog.Cache(ins)
	return catalog.BySID(ins.ID)
}
