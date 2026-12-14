package series

import (
	"testing"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"

	utils2 "github.com/banbox/banexg/utils"
)

func testResample(t *testing.T, exs *orm.Instrument, cal *calendar.Calendar, tf string, fromTF string, bars []*banexg.Kline) ([]*orm.DataSeries, bool) {
	t.Helper()
	rows := KLinesToSeries(exs, fromTF, bars, nil, false, true)
	out, done, err := orm.ResampleDataSeries(exs, tf, rows, nil, int64(utils2.TFToSecs(tf))*1000, 0,
		int64(utils2.TFToSecs(fromTF))*1000, cal, false)
	if err != nil {
		t.Fatalf("resample %s -> %s: %v", fromTF, tf, err)
	}
	return out, done
}

// Around the clock the buckets of every timeframe are the epoch grid the old AlignTfMSecs arithmetic produced,
// including the Monday origin of weeks and the origin of 3-day bars.
func TestResampleAroundTheClockMatchesEpochGrid(t *testing.T) {
	exs := &orm.Instrument{ID: 1, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	start := int64(1_700_000_000_000) / ormtest.TestDayMS * ormtest.TestDayMS
	hours := ormtest.TestCalBars(calendar.FullDay, ormtest.TestHourMS, start, start+40*ormtest.TestDayMS)
	minutes := ormtest.TestCalBars(calendar.FullDay, ormtest.TestMinMS, start, start+3*ormtest.TestDayMS)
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
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231, 20240404, 20240405, 20240501, 20240502, 20240503)
	exs := &orm.Instrument{ID: 2, Scope: "XSHG", Kind: orm.KindSpot, Symbol: "600000", Base: "600000", Quote: "CNY", CalendarID: "XSHG"}
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	minutes := ormtest.TestCalBars(cal, ormtest.TestMinMS, at("2024-03-29 00:00"), at("2024-04-10 00:00"))
	// 240 one-minute bars a day; 03-29 (Fri), 04-01..03, 04-08, 04-09.
	if len(minutes) != 6*240 {
		t.Fatalf("calendar expects %d 1m bars, want %d", len(minutes), 6*240)
	}

	hourly, _ := testResample(t, exs, cal, "1h", "1m", minutes[:240])
	ormtest.TestAssertAgg(t, tz, "1h", hourly, []ormtest.TestAggBar{
		{Start: "2024-03-29 09:30", End: "2024-03-29 10:30", Bars: 60}, {Start: "2024-03-29 10:30", End: "2024-03-29 11:30", Bars: 60},
		{Start: "2024-03-29 13:00", End: "2024-03-29 14:00", Bars: 60}, {Start: "2024-03-29 14:00", End: "2024-03-29 15:00", Bars: 60},
	})
	daily, done := testResample(t, exs, cal, "1d", "1m", minutes)
	if !done {
		t.Fatal("the last daily bar ends with its last 1m bar")
	}
	ormtest.TestAssertAgg(t, tz, "1d", daily, []ormtest.TestAggBar{
		{Start: "2024-03-29 00:00", End: "2024-03-29 15:00", Bars: 240}, {Start: "2024-04-01 00:00", End: "2024-04-01 15:00", Bars: 240},
		{Start: "2024-04-02 00:00", End: "2024-04-02 15:00", Bars: 240}, {Start: "2024-04-03 00:00", End: "2024-04-03 15:00", Bars: 240},
		{Start: "2024-04-08 00:00", End: "2024-04-08 15:00", Bars: 240}, {Start: "2024-04-09 00:00", End: "2024-04-09 15:00", Bars: 240},
	})
	// Nothing may assume TimeMS <= sub-bar time: the daily label (midnight) precedes every source bar, and the
	// bar is not complete before its EndMS.
	if daily[0].TimeMS >= minutes[0].Time || daily[0].EndMS != minutes[239].Time+ormtest.TestMinMS {
		t.Fatalf("daily bar %d -> %d does not wrap its sessions", daily[0].TimeMS, daily[0].EndMS)
	}
	weekly, _ := testResample(t, exs, cal, "1w", "1m", minutes)
	ormtest.TestAssertAgg(t, tz, "1w", weekly, []ormtest.TestAggBar{
		{Start: "2024-03-25 00:00", End: "2024-03-29 15:00", Bars: 240}, // only Friday is in the input
		{Start: "2024-04-01 00:00", End: "2024-04-03 15:00", Bars: 720}, // the holiday shortens the week
		{Start: "2024-04-08 00:00", End: "2024-04-12 15:00", Bars: 480}, // unfinished: ends on Friday
	})
	monthly, done := testResample(t, exs, cal, "1M", "1m", minutes)
	if done {
		t.Fatal("April is not complete on 04-09")
	}
	ormtest.TestAssertAgg(t, tz, "1M", monthly, []ormtest.TestAggBar{
		{Start: "2024-03-01 00:00", End: "2024-03-29 15:00", Bars: 240},
		{Start: "2024-04-01 00:00", End: "2024-04-30 15:00", Bars: 1200},
	})
	// From the stored chain: 15m -> 1h gives the same hourly bars as 1m -> 1h.
	quarters, _ := testResample(t, exs, cal, "15m", "1m", minutes[:240])
	if len(quarters) != 16 {
		t.Fatalf("%d 15m bars a day, want 16", len(quarters))
	}
	chain, _, err := orm.ResampleDataSeries(exs, "1h", quarters, nil, ormtest.TestHourMS, 0, 15*ormtest.TestMinMS, cal, false)
	if err != nil {
		t.Fatal(err)
	}
	ormtest.TestAssertAgg(t, tz, "1h from 15m", chain, []ormtest.TestAggBar{
		{Start: "2024-03-29 09:30", End: "2024-03-29 10:30", Bars: 60}, {Start: "2024-03-29 10:30", End: "2024-03-29 11:30", Bars: 60},
		{Start: "2024-03-29 13:00", End: "2024-03-29 14:00", Bars: 60}, {Start: "2024-03-29 14:00", End: "2024-03-29 15:00", Bars: 60},
	})
}

// US equities trade 09:30-16:00 New York time: the UTC time of the session moves with daylight saving, the
// bars do not. 2024-03-10 is the switch to summer time.
func TestResampleUSSessionsAcrossDST(t *testing.T) {
	const tz = "America/New_York"
	cal := ormtest.TestTemplateCalendar(t, calendar.TemplateSpec{
		TZ: tz, From: 20240101, To: 20241231,
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60}},
	}, true)
	exs := &orm.Instrument{ID: 3, Scope: "XNYS", Kind: orm.KindSpot, Symbol: "AAPL", Base: "AAPL", Quote: "USD", CalendarID: "XNYS"}
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	minutes := ormtest.TestCalBars(cal, ormtest.TestMinMS, at("2024-03-08 00:00"), at("2024-03-12 00:00"))
	if len(minutes) != 2*390 {
		t.Fatalf("%d 1m bars, want %d", len(minutes), 2*390)
	}
	// Friday opens at 14:30 UTC, Monday at 13:30 UTC.
	if minutes[0].Time%ormtest.TestDayMS != 14*ormtest.TestHourMS+30*ormtest.TestMinMS || minutes[390].Time%ormtest.TestDayMS != 13*ormtest.TestHourMS+30*ormtest.TestMinMS {
		t.Fatalf("session opens at %d and %d ms of the UTC day", minutes[0].Time%ormtest.TestDayMS, minutes[390].Time%ormtest.TestDayMS)
	}
	hourly, _ := testResample(t, exs, cal, "1h", "1m", minutes)
	if len(hourly) != 14 {
		t.Fatalf("%d hourly bars, want 7 a day", len(hourly))
	}
	ormtest.TestAssertAgg(t, tz, "1h", []*orm.DataSeries{hourly[0], hourly[6], hourly[7], hourly[13]}, []ormtest.TestAggBar{
		{Start: "2024-03-08 09:30", End: "2024-03-08 10:30", Bars: 60}, {Start: "2024-03-08 15:30", End: "2024-03-08 16:00", Bars: 30},
		{Start: "2024-03-11 09:30", End: "2024-03-11 10:30", Bars: 60}, {Start: "2024-03-11 15:30", End: "2024-03-11 16:00", Bars: 30},
	})
	daily, _ := testResample(t, exs, cal, "1d", "1m", minutes)
	ormtest.TestAssertAgg(t, tz, "1d", daily, []ormtest.TestAggBar{
		{Start: "2024-03-08 00:00", End: "2024-03-08 16:00", Bars: 390}, {Start: "2024-03-11 00:00", End: "2024-03-11 16:00", Bars: 390},
	})
}

// China futures: the night session 21:00-23:00 belongs to the NEXT trading day, Friday night to Monday.
func TestResampleNightSessionBelongsToNextTradingDay(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := ormtest.TestTemplateCalendar(t, calendar.TemplateSpec{
		TZ: tz, From: 20240101, To: 20241231,
		Sessions: []calendar.Template{
			{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
			{Kind: calendar.KindRegular, Start: 9 * 60, End: 10*60 + 15},
			{Kind: calendar.KindRegular, Start: 10*60 + 30, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13*60 + 30, End: 15 * 60},
		},
	}, true)
	exs := &orm.Instrument{ID: 4, Scope: "XSGE", Kind: orm.KindFuture, Symbol: "rb2410", Base: "rb", Quote: "CNY", CalendarID: "XSGE"}
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	// From Thursday's close to Tuesday's close: Thu night + Fri day, Fri night + Mon day, Mon night + Tue day.
	minutes := ormtest.TestCalBars(cal, ormtest.TestMinMS, at("2024-03-07 15:00"), at("2024-03-12 15:00"))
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
	ormtest.TestAssertAgg(t, tz, "1d", daily, []ormtest.TestAggBar{
		{Start: "2024-03-08 00:00", End: "2024-03-08 15:00", Bars: dayBars},
		{Start: "2024-03-11 00:00", End: "2024-03-11 15:00", Bars: dayBars}, // Friday night is Monday's
		{Start: "2024-03-12 00:00", End: "2024-03-12 15:00", Bars: dayBars},
	})
	// Friday night's bars start BEFORE the label of the daily bar they belong to, by more than two days.
	if first := minutes[dayBars].Time; first >= daily[1].TimeMS || daily[1].TimeMS-first < 2*ormtest.TestDayMS {
		t.Fatalf("friday night %d vs monday label %d", first, daily[1].TimeMS)
	}
	weekly, _ := testResample(t, exs, cal, "1w", "1m", minutes)
	ormtest.TestAssertAgg(t, tz, "1w", weekly, []ormtest.TestAggBar{
		{Start: "2024-03-04 00:00", End: "2024-03-08 15:00", Bars: dayBars},
		{Start: "2024-03-11 00:00", End: "2024-03-15 15:00", Bars: 2 * dayBars},
	})
	hourly, _ := testResample(t, exs, cal, "1h", "1m", minutes[:dayBars])
	// Anchored at the open of the trading day (21:00), counted in trading minutes across the breaks.
	ormtest.TestAssertAgg(t, tz, "1h", hourly, []ormtest.TestAggBar{
		{Start: "2024-03-07 21:00", End: "2024-03-07 22:00", Bars: 60}, {Start: "2024-03-07 22:00", End: "2024-03-07 23:00", Bars: 60},
		{Start: "2024-03-08 09:00", End: "2024-03-08 10:00", Bars: 60}, {Start: "2024-03-08 10:00", End: "2024-03-08 11:15", Bars: 60},
		{Start: "2024-03-08 11:15", End: "2024-03-08 14:15", Bars: 60}, {Start: "2024-03-08 14:15", End: "2024-03-08 15:00", Bars: 45},
	})
}

// A half day ends early: its last intraday bar and its daily bar end at the early close.
func TestResampleHalfDay(t *testing.T) {
	const tz = "America/New_York"
	cal := ormtest.TestTemplateCalendar(t, calendar.TemplateSpec{
		TZ: tz, From: 20240101, To: 20241231, Holidays: []int32{20240704},
		EarlyClose: map[int32]int{20240703: 13 * 60},
		Sessions:   []calendar.Template{{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60}},
	}, true)
	exs := &orm.Instrument{ID: 5, Scope: "XNYS", Kind: orm.KindSpot, Symbol: "AAPL", CalendarID: "XNYS"}
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	minutes := ormtest.TestCalBars(cal, ormtest.TestMinMS, at("2024-07-03 00:00"), at("2024-07-06 00:00"))
	if len(minutes) != 210+390 {
		t.Fatalf("%d 1m bars, want %d", len(minutes), 210+390)
	}
	daily, _ := testResample(t, exs, cal, "1d", "1m", minutes)
	ormtest.TestAssertAgg(t, tz, "1d", daily, []ormtest.TestAggBar{
		{Start: "2024-07-03 00:00", End: "2024-07-03 13:00", Bars: 210}, {Start: "2024-07-05 00:00", End: "2024-07-05 16:00", Bars: 390},
	})
	hourly, _ := testResample(t, exs, cal, "1h", "1m", minutes[:210])
	ormtest.TestAssertAgg(t, tz, "1h", hourly, []ormtest.TestAggBar{
		{Start: "2024-07-03 09:30", End: "2024-07-03 10:30", Bars: 60}, {Start: "2024-07-03 10:30", End: "2024-07-03 11:30", Bars: 60},
		{Start: "2024-07-03 11:30", End: "2024-07-03 12:30", Bars: 60}, {Start: "2024-07-03 12:30", End: "2024-07-03 13:00", Bars: 30},
	})
}

// A request for "limit bars back from end" counts trading bars; the written range of a series ends at the
// label of the next expected bar, so consecutive sessions form one contiguous range.
func TestRequestWindowAndWrittenRangeOnSessionCalendar(t *testing.T) {
	const tz = "Asia/Shanghai"
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231)
	// Monday 10:00: 8 hourly bars back are Monday's first... none complete yet, so Friday's 4 and Thursday's 4.
	start, end := ParseDownArgsCal(cal, ormtest.TestHourMS, 0, at("2024-03-11 10:00"), 8, false, 0)
	if start != at("2024-03-07 09:30") || end != at("2024-03-11 09:30") {
		t.Fatalf("8 hourly bars back = %d..%d", start, end)
	}
	// With the unfinished bar the end moves one bar on.
	if _, end = ParseDownArgsCal(cal, ormtest.TestHourMS, 0, at("2024-03-11 10:00"), 8, true, 0); end != at("2024-03-11 10:30") {
		t.Fatalf("end with the unfinished bar = %d", end)
	}
	// 3 daily bars forward from a Friday reach over the weekend.
	start, end = ParseDownArgsCal(cal, ormtest.TestDayMS, at("2024-03-08 00:00"), 0, 3, false, at("2024-06-01 00:00"))
	if start != at("2024-03-08 00:00") || end != at("2024-03-13 00:00") {
		t.Fatalf("3 daily bars forward = %d..%d", start, end)
	}
	// Around the clock: the old arithmetic.
	now := int64(1_700_000_123_456)
	start, end = ParseDownArgsAt(ormtest.TestHourMS, 0, 0, 10, false, now)
	if wantEnd := now / ormtest.TestHourMS * ormtest.TestHourMS; end != wantEnd || start != wantEnd-10*ormtest.TestHourMS {
		t.Fatalf("round-the-clock window = %d..%d", start, end)
	}
	// The stop of a written range: the next expected label.
	if got := cal.Bind(ormtest.TestMinMS).Next(at("2024-03-08 14:59")); got != at("2024-03-11 09:30") {
		t.Fatalf("range stop after Friday's last bar = %d", got)
	}
	if got := cal.Bind(ormtest.TestMinMS).Next(at("2024-03-08 11:29")); got != at("2024-03-08 13:00") {
		t.Fatalf("range stop before lunch = %d", got)
	}
}

// Which stored timeframe is downloaded and which is aggregated depends on the calendar only.
func TestStoredTimeframeSourcesBySessionCalendar(t *testing.T) {
	catalog := ormCatalog.NewCatalog()
	session := catalogtest.TestBindCalendar(catalog, &orm.Instrument{ID: 6, Scope: "XSHG", Kind: orm.KindSpot, Symbol: "600000"},
		"XSHG", ormtest.TestAShareCalendar(t, 20240101, 20241231))
	crypto := &orm.Instrument{ID: 7, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT"}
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
