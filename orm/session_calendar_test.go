package orm

import (
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banexg"
	utils2 "github.com/banbox/banexg/utils"
)

const (
	testMinMS  = int64(60_000)
	testHourMS = 60 * testMinMS
	testDayMS  = 24 * testHourMS
)

// testCalBars returns one bar per label of tfMS the calendar expects in [startMS, endMS): open = minutes since
// the epoch of the label, so every source bar is identifiable in an aggregated bar.
func testCalBars(cal *calendar.Calendar, tfMS, startMS, endMS int64) []*banexg.Kline {
	var out []*banexg.Kline
	for label := cal.Bind(tfMS).First(startMS); label < endMS; label = cal.Bind(tfMS).Next(label) {
		price := float64(label / testMinMS)
		out = append(out, &banexg.Kline{Time: label, Open: price, High: price + 2, Low: price - 2, Close: price + 1, Volume: 1})
	}
	return out
}

type testAggBar struct {
	start, end string
	bars       float64
}

func testResample(t *testing.T, exs *Instrument, cal *calendar.Calendar, tf string, fromTF string, bars []*banexg.Kline) ([]*DataSeries, bool) {
	t.Helper()
	rows := KLinesToSeries(exs, fromTF, bars, nil, false, true)
	out, done, err := ResampleDataSeries(exs, tf, rows, nil, int64(utils2.TFToSecs(tf))*1000, 0,
		int64(utils2.TFToSecs(fromTF))*1000, cal, false)
	if err != nil {
		t.Fatalf("resample %s -> %s: %v", fromTF, tf, err)
	}
	return out, done
}

func testAssertAgg(t *testing.T, tz, name string, rows []*DataSeries, want []testAggBar) {
	t.Helper()
	loc, _ := time.LoadLocation(tz)
	show := func(ms int64) string { return time.UnixMilli(ms).In(loc).Format("2006-01-02 15:04") }
	if len(rows) != len(want) {
		got := make([]string, 0, len(rows))
		for _, row := range rows {
			got = append(got, show(row.TimeMS)+" -> "+show(row.EndMS))
		}
		t.Fatalf("%s: %d bars, want %d: %v", name, len(rows), len(want), got)
	}
	for i, row := range rows {
		vol, _ := row.FloatValue("volume")
		if show(row.TimeMS) != want[i].start || show(row.EndMS) != want[i].end || vol != want[i].bars {
			t.Errorf("%s bar %d = %s -> %s vol %v, want %s -> %s vol %v", name, i,
				show(row.TimeMS), show(row.EndMS), vol, want[i].start, want[i].end, want[i].bars)
		}
	}
}

// Around the clock the buckets of every timeframe are the epoch grid the old AlignTfMSecs arithmetic produced,
// including the Monday origin of weeks and the origin of 3-day bars.
func TestResampleAroundTheClockMatchesEpochGrid(t *testing.T) {
	exs := &Instrument{ID: 1, Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	start := int64(1_700_000_000_000) / testDayMS * testDayMS
	hours := testCalBars(calendar.FullDay, testHourMS, start, start+40*testDayMS)
	minutes := testCalBars(calendar.FullDay, testMinMS, start, start+3*testDayMS)
	cases := []struct {
		tf, from string
		bars     []*banexg.Kline
	}{
		{"5m", "1m", minutes}, {"15m", "1m", minutes}, {"1h", "1m", minutes}, {"4h", "1h", hours},
		{"1d", "1h", hours}, {"3d", "1h", hours}, {"1w", "1h", hours},
	}
	for _, c := range cases {
		tfMS := int64(utils2.TFToSecs(c.tf)) * 1000
		fromMS := int64(utils2.TFToSecs(c.from)) * 1000
		for _, cal := range []*calendar.Calendar{nil, calendar.FullDay} {
			rows, _ := testResample(t, exs, cal, c.tf, c.from, c.bars)
			if len(rows) == 0 {
				t.Fatalf("%s: no bars", c.tf)
			}
			// The old formulas: label = AlignTfMSecs(time), end = label + tf, one bar per bucket in order.
			want := utils2.AlignTfMSecs(c.bars[0].Time, tfMS)
			for i, row := range rows {
				if row.TimeMS != want || row.EndMS != want+tfMS {
					t.Fatalf("%s bar %d = %d -> %d, want %d -> %d", c.tf, i, row.TimeMS, row.EndMS, want, want+tfMS)
				}
				// The volume counts the source bars: those of the fixed bucket that are in the input.
				lo, hi := max(want, c.bars[0].Time), min(want+tfMS, c.bars[len(c.bars)-1].Time+fromMS)
				if vol, _ := row.FloatValue("volume"); vol != float64((hi-lo)/fromMS) {
					t.Fatalf("%s bar %d holds %v source bars, want %d", c.tf, i, vol, (hi-lo)/fromMS)
				}
				want += tfMS
			}
		}
	}
}

// A-shares: 09:30-11:30 and 13:00-15:00. Hourly bars are anchored at the session open and never span the lunch
// break; a daily bar is labelled with the local midnight and ends at the close; weeks and months follow the
// trading days.
func TestResampleAShareSessions(t *testing.T) {
	const tz = "Asia/Shanghai"
	// 2024-04-04 and 04-05 are the Qingming holiday; 2024-05-01..03 Labour Day.
	cal := testAShareCalendar(t, 20240101, 20241231, 20240404, 20240405, 20240501, 20240502, 20240503)
	exs := &Instrument{ID: 2, Scope: "XSHG", Kind: KindSpot, Symbol: "600000", Base: "600000", Quote: "CNY", CalendarID: "XSHG"}
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	minutes := testCalBars(cal, testMinMS, at("2024-03-29 00:00"), at("2024-04-10 00:00"))
	// 240 one-minute bars a day; 03-29 (Fri), 04-01..03, 04-08, 04-09.
	if len(minutes) != 6*240 {
		t.Fatalf("calendar expects %d 1m bars, want %d", len(minutes), 6*240)
	}

	hourly, _ := testResample(t, exs, cal, "1h", "1m", minutes[:240])
	testAssertAgg(t, tz, "1h", hourly, []testAggBar{
		{"2024-03-29 09:30", "2024-03-29 10:30", 60}, {"2024-03-29 10:30", "2024-03-29 11:30", 60},
		{"2024-03-29 13:00", "2024-03-29 14:00", 60}, {"2024-03-29 14:00", "2024-03-29 15:00", 60},
	})
	daily, done := testResample(t, exs, cal, "1d", "1m", minutes)
	if !done {
		t.Fatal("the last daily bar ends with its last 1m bar")
	}
	testAssertAgg(t, tz, "1d", daily, []testAggBar{
		{"2024-03-29 00:00", "2024-03-29 15:00", 240}, {"2024-04-01 00:00", "2024-04-01 15:00", 240},
		{"2024-04-02 00:00", "2024-04-02 15:00", 240}, {"2024-04-03 00:00", "2024-04-03 15:00", 240},
		{"2024-04-08 00:00", "2024-04-08 15:00", 240}, {"2024-04-09 00:00", "2024-04-09 15:00", 240},
	})
	// Nothing may assume TimeMS <= sub-bar time: the daily label (midnight) precedes every source bar, and the
	// bar is not complete before its EndMS.
	if daily[0].TimeMS >= minutes[0].Time || daily[0].EndMS != minutes[239].Time+testMinMS {
		t.Fatalf("daily bar %d -> %d does not wrap its sessions", daily[0].TimeMS, daily[0].EndMS)
	}
	weekly, _ := testResample(t, exs, cal, "1w", "1m", minutes)
	testAssertAgg(t, tz, "1w", weekly, []testAggBar{
		{"2024-03-25 00:00", "2024-03-29 15:00", 240}, // only Friday is in the input
		{"2024-04-01 00:00", "2024-04-03 15:00", 720}, // the holiday shortens the week
		{"2024-04-08 00:00", "2024-04-12 15:00", 480}, // unfinished: ends on Friday
	})
	monthly, done := testResample(t, exs, cal, "1M", "1m", minutes)
	if done {
		t.Fatal("April is not complete on 04-09")
	}
	testAssertAgg(t, tz, "1M", monthly, []testAggBar{
		{"2024-03-01 00:00", "2024-03-29 15:00", 240},
		{"2024-04-01 00:00", "2024-04-30 15:00", 1200},
	})
	// From the stored chain: 15m -> 1h gives the same hourly bars as 1m -> 1h.
	quarters, _ := testResample(t, exs, cal, "15m", "1m", minutes[:240])
	if len(quarters) != 16 {
		t.Fatalf("%d 15m bars a day, want 16", len(quarters))
	}
	chain, _, err := ResampleDataSeries(exs, "1h", quarters, nil, testHourMS, 0, 15*testMinMS, cal, false)
	if err != nil {
		t.Fatal(err)
	}
	testAssertAgg(t, tz, "1h from 15m", chain, []testAggBar{
		{"2024-03-29 09:30", "2024-03-29 10:30", 60}, {"2024-03-29 10:30", "2024-03-29 11:30", 60},
		{"2024-03-29 13:00", "2024-03-29 14:00", 60}, {"2024-03-29 14:00", "2024-03-29 15:00", 60},
	})
}

// US equities trade 09:30-16:00 New York time: the UTC time of the session moves with daylight saving, the
// bars do not. 2024-03-10 is the switch to summer time.
func TestResampleUSSessionsAcrossDST(t *testing.T) {
	const tz = "America/New_York"
	cal := testTemplateCalendar(t, calendar.TemplateSpec{
		TZ: tz, From: 20240101, To: 20241231,
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60}},
	}, true)
	exs := &Instrument{ID: 3, Scope: "XNYS", Kind: KindSpot, Symbol: "AAPL", Base: "AAPL", Quote: "USD", CalendarID: "XNYS"}
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	minutes := testCalBars(cal, testMinMS, at("2024-03-08 00:00"), at("2024-03-12 00:00"))
	if len(minutes) != 2*390 {
		t.Fatalf("%d 1m bars, want %d", len(minutes), 2*390)
	}
	// Friday opens at 14:30 UTC, Monday at 13:30 UTC.
	if minutes[0].Time%testDayMS != 14*testHourMS+30*testMinMS || minutes[390].Time%testDayMS != 13*testHourMS+30*testMinMS {
		t.Fatalf("session opens at %d and %d ms of the UTC day", minutes[0].Time%testDayMS, minutes[390].Time%testDayMS)
	}
	hourly, _ := testResample(t, exs, cal, "1h", "1m", minutes)
	if len(hourly) != 14 {
		t.Fatalf("%d hourly bars, want 7 a day", len(hourly))
	}
	testAssertAgg(t, tz, "1h", []*DataSeries{hourly[0], hourly[6], hourly[7], hourly[13]}, []testAggBar{
		{"2024-03-08 09:30", "2024-03-08 10:30", 60}, {"2024-03-08 15:30", "2024-03-08 16:00", 30},
		{"2024-03-11 09:30", "2024-03-11 10:30", 60}, {"2024-03-11 15:30", "2024-03-11 16:00", 30},
	})
	daily, _ := testResample(t, exs, cal, "1d", "1m", minutes)
	testAssertAgg(t, tz, "1d", daily, []testAggBar{
		{"2024-03-08 00:00", "2024-03-08 16:00", 390}, {"2024-03-11 00:00", "2024-03-11 16:00", 390},
	})
}

// China futures: the night session 21:00-23:00 belongs to the NEXT trading day, Friday night to Monday.
func TestResampleNightSessionBelongsToNextTradingDay(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := testTemplateCalendar(t, calendar.TemplateSpec{
		TZ: tz, From: 20240101, To: 20241231,
		Sessions: []calendar.Template{
			{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
			{Kind: calendar.KindRegular, Start: 9 * 60, End: 10*60 + 15},
			{Kind: calendar.KindRegular, Start: 10*60 + 30, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13*60 + 30, End: 15 * 60},
		},
	}, true)
	exs := &Instrument{ID: 4, Scope: "XSGE", Kind: KindFuture, Symbol: "rb2410", Base: "rb", Quote: "CNY", CalendarID: "XSGE"}
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	// From Thursday's close to Tuesday's close: Thu night + Fri day, Fri night + Mon day, Mon night + Tue day.
	minutes := testCalBars(cal, testMinMS, at("2024-03-07 15:00"), at("2024-03-12 15:00"))
	const dayBars = 120 + 75 + 60 + 90
	if len(minutes) != 3*dayBars {
		t.Fatalf("%d 1m bars, want %d", len(minutes), 3*dayBars)
	}
	if minutes[0].Time != at("2024-03-07 21:00") || minutes[dayBars].Time != at("2024-03-08 21:00") {
		t.Fatal("the trading day does not start with the night session")
	}
	daily, done := testResample(t, exs, cal, "1d", "1m", minutes)
	if !done {
		t.Fatal("Tuesday ends with its last bar")
	}
	testAssertAgg(t, tz, "1d", daily, []testAggBar{
		{"2024-03-08 00:00", "2024-03-08 15:00", dayBars},
		{"2024-03-11 00:00", "2024-03-11 15:00", dayBars}, // Friday night is Monday's
		{"2024-03-12 00:00", "2024-03-12 15:00", dayBars},
	})
	// Friday night's bars start BEFORE the label of the daily bar they belong to, by more than two days.
	if first := minutes[dayBars].Time; first >= daily[1].TimeMS || daily[1].TimeMS-first < 2*testDayMS {
		t.Fatalf("friday night %d vs monday label %d", first, daily[1].TimeMS)
	}
	weekly, _ := testResample(t, exs, cal, "1w", "1m", minutes)
	testAssertAgg(t, tz, "1w", weekly, []testAggBar{
		{"2024-03-04 00:00", "2024-03-08 15:00", dayBars},
		{"2024-03-11 00:00", "2024-03-15 15:00", 2 * dayBars},
	})
	hourly, _ := testResample(t, exs, cal, "1h", "1m", minutes[:dayBars])
	// Anchored at the open of the trading day (21:00), counted in trading minutes across the breaks.
	testAssertAgg(t, tz, "1h", hourly, []testAggBar{
		{"2024-03-07 21:00", "2024-03-07 22:00", 60}, {"2024-03-07 22:00", "2024-03-07 23:00", 60},
		{"2024-03-08 09:00", "2024-03-08 10:00", 60}, {"2024-03-08 10:00", "2024-03-08 11:15", 60},
		{"2024-03-08 11:15", "2024-03-08 14:15", 60}, {"2024-03-08 14:15", "2024-03-08 15:00", 45},
	})
}

// A half day ends early: its last intraday bar and its daily bar end at the early close.
func TestResampleHalfDay(t *testing.T) {
	const tz = "America/New_York"
	cal := testTemplateCalendar(t, calendar.TemplateSpec{
		TZ: tz, From: 20240101, To: 20241231, Holidays: []int32{20240704},
		EarlyClose: map[int32]int{20240703: 13 * 60},
		Sessions:   []calendar.Template{{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60}},
	}, true)
	exs := &Instrument{ID: 5, Scope: "XNYS", Kind: KindSpot, Symbol: "AAPL", CalendarID: "XNYS"}
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	minutes := testCalBars(cal, testMinMS, at("2024-07-03 00:00"), at("2024-07-06 00:00"))
	if len(minutes) != 210+390 {
		t.Fatalf("%d 1m bars, want %d", len(minutes), 210+390)
	}
	daily, _ := testResample(t, exs, cal, "1d", "1m", minutes)
	testAssertAgg(t, tz, "1d", daily, []testAggBar{
		{"2024-07-03 00:00", "2024-07-03 13:00", 210}, {"2024-07-05 00:00", "2024-07-05 16:00", 390},
	})
	hourly, _ := testResample(t, exs, cal, "1h", "1m", minutes[:210])
	testAssertAgg(t, tz, "1h", hourly, []testAggBar{
		{"2024-07-03 09:30", "2024-07-03 10:30", 60}, {"2024-07-03 10:30", "2024-07-03 11:30", 60},
		{"2024-07-03 11:30", "2024-07-03 12:30", 60}, {"2024-07-03 12:30", "2024-07-03 13:00", 30},
	})
}

// Hole detection and the expected-bar counts of sranges follow the calendar: closed time is never a hole, a
// missing bar in a session is one, and a calendar whose holidays are unknown tolerates a whole missing day.
func TestBarHolesAndExpectedCountsFollowCalendar(t *testing.T) {
	const tz = "Asia/Shanghai"
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	known := testAShareCalendar(t, 20240101, 20241231, 20240404, 20240405)
	start, end := at("2024-04-01 00:00"), at("2024-04-10 00:00")
	times := func(cal *calendar.Calendar, skip func(int64) bool) []int64 {
		var out []int64
		for _, bar := range testCalBars(cal, testMinMS, start, end) {
			if skip == nil || !skip(bar.Time) {
				out = append(out, bar.Time)
			}
		}
		return out
	}
	// 04-01..03, 04-08, 04-09: five trading days.
	if got := known.Bind(testMinMS).Count(start, end); got != 5*240 {
		t.Fatalf("expected 1m bars = %d, want %d", got, 5*240)
	}
	if got := known.Bind(testHourMS).Count(start, end); got != 5*4 {
		t.Fatalf("expected 1h bars = %d, want 20", got)
	}
	if got := known.Bind(testDayMS).Count(start, end); got != 5 {
		t.Fatalf("expected 1d bars = %d, want 5", got)
	}
	if holes := barHoles(known, times(known, nil), testMinMS, start, end); len(holes) != 0 {
		t.Fatalf("a complete series has holes across lunch, nights, the weekend and the holiday: %+v", holes)
	}
	// 10 minutes missing inside a session.
	gapStart, gapStop := at("2024-04-02 10:00"), at("2024-04-02 10:10")
	inSession := func(ts int64) bool { return ts >= gapStart && ts < gapStop }
	holes := barHoles(known, times(known, inSession), testMinMS, start, end)
	if len(holes) != 1 || holes[0].Start != gapStart || holes[0].Stop != gapStop {
		t.Fatalf("in-session hole = %+v, want [%d, %d)", holes, gapStart, gapStop)
	}
	if got := MissingBars(known, testMinMS, gapStart, gapStop); got != 10 {
		t.Fatalf("missing bars in the hole = %d, want 10", got)
	}
	// The afternoon and the next morning missing: one hole from 13:00, counted without the night.
	gapStart, gapStop = at("2024-04-02 13:00"), at("2024-04-03 11:30")
	holes = barHoles(known, times(known, inSession2(gapStart, gapStop)), testMinMS, start, end)
	if len(holes) != 1 || holes[0].Start != gapStart || holes[0].Stop != at("2024-04-03 13:00") {
		t.Fatalf("hole across a night = %+v", holes)
	}
	if got := MissingBars(known, testMinMS, holes[0].Start, holes[0].Stop); got != 120+120 {
		t.Fatalf("missing bars across a night = %d, want 240", got)
	}
	// A whole day missing on a provider calendar is a hole...
	day := func(ts int64) bool { return ts >= at("2024-04-08 00:00") && ts < at("2024-04-09 00:00") }
	if holes = barHoles(known, times(known, day), testMinMS, start, end); len(holes) != 1 {
		t.Fatalf("a missing trading day of a provider calendar is a hole: %+v", holes)
	}
	// ...but not on a template calendar, which does not know the holidays (04-04 and 04-05 are listed there).
	template := testTemplateCalendar(t, calendar.TemplateSpec{
		TZ: tz, From: 20240101, To: 20241231,
		Sessions: []calendar.Template{
			{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60},
		},
	}, false)
	if template.HolidaysKnown() || template.Bind(testDayMS).Count(start, end) != 7 {
		t.Fatalf("template calendar: holidays known=%v days=%d", template.HolidaysKnown(), template.Bind(testDayMS).Count(start, end))
	}
	if holes = barHoles(template, times(known, nil), testMinMS, start, end); len(holes) != 0 {
		t.Fatalf("unlisted holidays are holes on a template calendar: %+v", holes)
	}
	if holes = barHoles(template, []int64{at("2024-04-01 00:00"), at("2024-04-08 00:00")}, testDayMS, start, end); len(holes) != 0 {
		t.Fatalf("missing daily bars are holes on a template calendar: %+v", holes)
	}
	if got := MissingBars(template, testMinMS, at("2024-04-04 00:00"), at("2024-04-08 00:00")); got != 0 {
		t.Fatalf("whole missing days count %d missing bars on a template calendar", got)
	}
	// An in-session hole is still a hole there.
	gapStart, gapStop = at("2024-04-02 10:00"), at("2024-04-02 10:10")
	holes = barHoles(template, times(known, inSession2(gapStart, gapStop)), testMinMS, start, end)
	if len(holes) != 1 || holes[0].Start != gapStart || holes[0].Stop != gapStop {
		t.Fatalf("in-session hole on a template calendar = %+v", holes)
	}
	// Around the clock every step is expected.
	if got := MissingBars(nil, testMinMS, start, start+90*testMinMS); got != 90 {
		t.Fatalf("round-the-clock missing bars = %d", got)
	}
}

func inSession2(start, stop int64) func(int64) bool {
	return func(ts int64) bool { return ts >= start && ts < stop }
}

// A request for "limit bars back from end" counts trading bars; the written range of a series ends at the
// label of the next expected bar, so consecutive sessions form one contiguous range.
func TestRequestWindowAndWrittenRangeOnSessionCalendar(t *testing.T) {
	const tz = "Asia/Shanghai"
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	cal := testAShareCalendar(t, 20240101, 20241231)
	// Monday 10:00: 8 hourly bars back are Monday's first... none complete yet, so Friday's 4 and Thursday's 4.
	start, end := parseDownArgsCal(cal, testHourMS, 0, at("2024-03-11 10:00"), 8, false, 0)
	if start != at("2024-03-07 09:30") || end != at("2024-03-11 09:30") {
		t.Fatalf("8 hourly bars back = %d..%d", start, end)
	}
	// With the unfinished bar the end moves one bar on.
	if _, end = parseDownArgsCal(cal, testHourMS, 0, at("2024-03-11 10:00"), 8, true, 0); end != at("2024-03-11 10:30") {
		t.Fatalf("end with the unfinished bar = %d", end)
	}
	// 3 daily bars forward from a Friday reach over the weekend.
	start, end = parseDownArgsCal(cal, testDayMS, at("2024-03-08 00:00"), 0, 3, false, at("2024-06-01 00:00"))
	if start != at("2024-03-08 00:00") || end != at("2024-03-13 00:00") {
		t.Fatalf("3 daily bars forward = %d..%d", start, end)
	}
	// Around the clock: the old arithmetic.
	now := int64(1_700_000_123_456)
	start, end = parseDownArgsAt(testHourMS, 0, 0, 10, false, now)
	if wantEnd := now / testHourMS * testHourMS; end != wantEnd || start != wantEnd-10*testHourMS {
		t.Fatalf("round-the-clock window = %d..%d", start, end)
	}
	// The stop of a written range: the next expected label.
	if got := cal.Bind(testMinMS).Next(at("2024-03-08 14:59")); got != at("2024-03-11 09:30") {
		t.Fatalf("range stop after Friday's last bar = %d", got)
	}
	if got := cal.Bind(testMinMS).Next(at("2024-03-08 11:29")); got != at("2024-03-08 13:00") {
		t.Fatalf("range stop before lunch = %d", got)
	}
}

// Which stored timeframe is downloaded and which is aggregated depends on the calendar only.
func TestStoredTimeframeSourcesBySessionCalendar(t *testing.T) {
	catalog := NewCatalog()
	session := testBindCalendar(catalog, &Instrument{ID: 6, Scope: "XSHG", Kind: KindSpot, Symbol: "600000"},
		"XSHG", testAShareCalendar(t, 20240101, 20241231))
	crypto := &Instrument{ID: 7, Scope: "test", Kind: KindSpot, Symbol: "BTC/USDT"}
	for tf, want := range map[string][2]string{
		"1m": {"1m", "1m"}, "5m": {"1m", "1m"}, "15m": {"15m", "1m"}, "1h": {"1h", "1m"}, "4h": {"1h", "1m"},
		"1d": {"1d", "1d"}, "1w": {"1d", "1d"},
	} {
		if got, err := GetDownTFFor(crypto, tf); err != nil || got != want[0] {
			t.Errorf("round-the-clock download timeframe of %s = %s (%v), want %s", tf, got, err, want[0])
		}
		if got, err := GetDownTFFor(session, tf); err != nil || got != want[1] {
			t.Errorf("session download timeframe of %s = %s (%v), want %s", tf, got, err, want[1])
		}
	}
	for _, agg := range GetKlineAggs() {
		wantSession := map[string]string{"5m": "1m", "15m": "5m", "1h": "15m"}[agg.TimeFrame]
		if got := agg.AggSource(session.Calendar()); got != wantSession {
			t.Errorf("session aggregation source of %s = %q, want %q", agg.TimeFrame, got, wantSession)
		}
		if got := agg.AggSource(crypto.Calendar()); got != agg.AggFrom {
			t.Errorf("round-the-clock aggregation source of %s = %q, want %q", agg.TimeFrame, got, agg.AggFrom)
		}
	}
}

// Vendors key a daily bar by its date: the UTC midnight of the date, the local midnight or the session open.
// On ingestion all of them land on the label of the trading day; bars on non-trading days are dropped.
func TestSessionBarsRelabelsVendorDailyBars(t *testing.T) {
	const tz = "Asia/Shanghai"
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	cal := testAShareCalendar(t, 20240101, 20241231, 20240404, 20240405)
	utcMidnight := func(text string) int64 { return testCalMS(t, "UTC", text) }
	bars := []*banexg.Kline{
		{Time: utcMidnight("2024-04-01 00:00"), Close: 1}, // UTC midnight of the date
		{Time: at("2024-04-02 00:00"), Close: 2},          // local midnight
		{Time: at("2024-04-03 09:30"), Close: 3},          // session open
		{Time: utcMidnight("2024-04-04 00:00"), Close: 4}, // a holiday: dropped
		{Time: utcMidnight("2024-04-08 00:00"), Close: 5},
	}
	got := sessionBars(cal, testDayMS, bars, at("2024-04-01 00:00"), at("2024-04-09 00:00"))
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
	ny := testTemplateCalendar(t, calendar.TemplateSpec{
		TZ: "America/New_York", From: 20240101, To: 20241231,
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60}},
	}, true)
	got = sessionBars(ny, testDayMS, []*banexg.Kline{{Time: utcMidnight("2024-03-11 00:00")}}, 0, at("2025-01-01 00:00"))
	if len(got) != 1 || got[0].Time != testCalMS(t, "America/New_York", "2024-03-11 00:00") {
		t.Fatalf("UTC-keyed US daily bar = %+v", got)
	}
}
