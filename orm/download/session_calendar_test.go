package download

import (
	"testing"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
)

// Vendors key a daily bar by its date: the UTC midnight of the date, the local midnight or the session open.
// On ingestion all of them land on the label of the trading day; bars on non-trading days are dropped.
func TestSessionBarsRelabelsVendorDailyBars(t *testing.T) {
	const tz = "Asia/Shanghai"
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231, 20240404, 20240405)
	utcMidnight := func(text string) int64 { return ormtest.TestCalMS(t, "UTC", text) }
	bars := []*banexg.Kline{
		{Time: utcMidnight("2024-04-01 00:00"), Close: 1}, // UTC midnight of the date
		{Time: at("2024-04-02 00:00"), Close: 2},          // local midnight
		{Time: at("2024-04-03 09:30"), Close: 3},          // session open
		{Time: utcMidnight("2024-04-04 00:00"), Close: 4}, // a holiday: dropped
		{Time: utcMidnight("2024-04-08 00:00"), Close: 5},
	}
	got := sessionBars(cal, ormtest.TestDayMS, bars, at("2024-04-01 00:00"), at("2024-04-09 00:00"))
	want := []string{"2024-04-01 00:00", "2024-04-02 00:00", "2024-04-03 00:00", "2024-04-08 00:00"}
	if len(got) != len(want) {
		t.Fatalf("%d daily bars kept, want %d", len(got), len(want))
	}
	for i, bar := range got {
		if bar.Time != at(want[i]) {
			t.Errorf("daily bar %d labelled %d, want %s", i, bar.Time, want[i])
		}
	}
	if bars[0].Time != utcMidnight("2024-04-01 00:00") {
		t.Fatal("the input bars were modified")
	}
	// West of Greenwich the UTC midnight of a date is the previous local evening: it still names that date.
	ny := ormtest.TestTemplateCalendar(t, calendar.TemplateSpec{
		TZ: "America/New_York", From: 20240101, To: 20241231,
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60}},
	}, true)
	got = sessionBars(ny, ormtest.TestDayMS, []*banexg.Kline{{Time: utcMidnight("2024-03-11 00:00")}}, 0, at("2025-01-01 00:00"))
	if len(got) != 1 || got[0].Time != ormtest.TestCalMS(t, "America/New_York", "2024-03-11 00:00") {
		t.Fatalf("UTC-keyed US daily bar = %+v", got)
	}
}
