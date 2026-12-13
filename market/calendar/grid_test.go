package calendar

import (
	"math/rand"
	"testing"
	"time"
)

// oldAlign is the epoch alignment the grid helpers replace (banexg utils.AlignTfMSecs): floor to seconds, then
// to the timeframe with the 3d / 1w origins.
func oldAlign(tfMS, ts int64) int64 {
	tf := tfMS / 1000
	secs := ts / 1000
	off := int64(0)
	if tf >= 3*86400 {
		if tf%(3*86400) == 0 {
			off = 86400
		} else if tf%(7*86400) == 0 {
			off = 4 * 86400
		}
	}
	return ((secs-off)/tf*tf + off) * 1000
}

func TestGridFullDayMatchesEpochFormulas(t *testing.T) {
	tfs := []int64{60, 180, 300, 900, 1800, 3600, 7200, 14400, 28800, 43200, 86400, 2 * 86400, 3 * 86400, 6 * 86400,
		7 * 86400, 14 * 86400, 30 * 86400}
	rnd := rand.New(rand.NewSource(7))
	for _, cal := range []*Calendar{nil, FullDay} {
		for _, tfSecs := range tfs {
			tf := tfSecs * 1000
			for i := 0; i < 2000; i++ {
				ts := 1_500_000_000_000 + rnd.Int63n(300_000_000_000)
				if i%5 == 0 {
					ts = oldAlign(tf, ts) // exact boundaries
				}
				want := oldAlign(tf, ts)
				if got := cal.Bind(tf).Align(ts); got != want {
					t.Fatalf("Align(%d, %d) = %d, want %d", tfSecs, ts, got, want)
				}
				if got := cal.Bind(tf).BarEnd(want); got != want+tf {
					t.Fatalf("BarEnd(%d, %d) = %d", tfSecs, want, got)
				}
				if got := cal.Bind(tf).Next(want); got != want+tf {
					t.Fatalf("NextBar(%d, %d) = %d", tfSecs, want, got)
				}
				if got := cal.Bind(tf).Prev(want); got != want-tf {
					t.Fatalf("PrevBar(%d, %d) = %d", tfSecs, want, got)
				}
				n := rnd.Intn(500)
				if got := cal.Bind(tf).Back(ts, n); got != want-int64(n)*tf {
					t.Fatalf("BarsBack(%d, %d, %d) = %d, want %d", tfSecs, ts, n, got, want-int64(n)*tf)
				}
				end := ts + rnd.Int63n(40*tf)
				// Old coverage maths: bars whose start is in [ts, end).
				first := oldAlign(tf, ts)
				if first < ts {
					first += tf
				}
				wantN := 0
				if first < end {
					wantN = int((end-first-1)/tf) + 1
				}
				if got := cal.Bind(tf).Count(ts, end); got != wantN {
					t.Fatalf("BarCount(%d, %d, %d) = %d, want %d", tfSecs, ts, end, got, wantN)
				}
			}
		}
		if !cal.Full() || !cal.IsOpenAt(0) || !cal.HolidaysKnown() {
			t.Fatal("a nil calendar and FullDay are always open")
		}
	}
	// Sub-second timeframes stay on the plain grid.
	if got := FullDay.Bind(500).Align(1_700_000_000_750); got != 1_700_000_000_500 {
		t.Fatalf("Align(500ms) = %d", got)
	}
}

func TestGridSessionCalendar(t *testing.T) {
	c := aShare(t)
	h := int64(h1) * 1000
	d := int64(d1) * 1000
	cases := []struct {
		name     string
		tf       int64
		ts, want string
	}{
		{"inside a bar", h, "2024-03-05 10:45", "2024-03-05 10:30"},
		{"lunch break: the afternoon bar is next", h, "2024-03-05 12:10", "2024-03-05 13:00"},
		{"after the close: tomorrow's first bar", h, "2024-03-05 15:30", "2024-03-06 09:30"},
		{"friday evening: monday", h, "2024-03-08 18:00", "2024-03-11 09:30"},
		{"daily bar forming", d, "2024-03-05 10:45", "2024-03-05 00:00"},
		{"daily after the close", d, "2024-03-05 15:00", "2024-03-06 00:00"},
		{"daily over the weekend", d, "2024-03-09 12:00", "2024-03-11 00:00"},
		{"weekly", 7 * d, "2024-03-06 10:00", "2024-03-04 00:00"},
	}
	for _, tc := range cases {
		if got := c.Bind(tc.tf).Align(at(tzSH, tc.ts)); got != at(tzSH, tc.want) {
			t.Errorf("%s: Align = %s, want %s", tc.name, show(tzSH, got), tc.want)
		}
	}
	// Every bar that starts before Align(ts) has ended by ts.
	for _, tf := range []int64{60_000, 5 * 60_000, h, d, 7 * d} {
		for ts := at(tzSH, "2024-03-01 00:00"); ts < at(tzSH, "2024-03-20 00:00"); ts += 7 * 60_000 {
			bound := c.Bind(tf).Align(ts)
			if prev := c.Bind(tf).Prev(bound); c.Bind(tf).BarEnd(prev) > ts {
				t.Fatalf("tf %d ts %s: bar %s is still open below the bound %s", tf, show(tzSH, ts), show(tzSH, prev), show(tzSH, bound))
			}
			if c.Bind(tf).BarEnd(bound) <= ts {
				t.Fatalf("tf %d ts %s: bound %s is already closed", tf, show(tzSH, ts), show(tzSH, bound))
			}
		}
	}
	if got := c.Bind(h).BarEnd(at(tzSH, "2024-03-05 10:30")); got != at(tzSH, "2024-03-05 11:30") {
		t.Errorf("BarEnd 1h = %s", show(tzSH, got))
	}
	if got := c.Bind(d).BarEnd(at(tzSH, "2024-03-05 00:00")); got != at(tzSH, "2024-03-05 15:00") {
		t.Errorf("BarEnd 1d = %s", show(tzSH, got))
	}
	if got := c.Bind(h).Next(at(tzSH, "2024-03-08 14:00")); got != at(tzSH, "2024-03-11 09:30") {
		t.Errorf("NextBar over the weekend = %s", show(tzSH, got))
	}
	if got := c.Bind(h).Prev(at(tzSH, "2024-03-11 09:30")); got != at(tzSH, "2024-03-08 14:00") {
		t.Errorf("PrevBar over the weekend = %s", show(tzSH, got))
	}
	// One trading week has 5 days of 4 hourly bars; the weekend adds nothing.
	if got := c.Bind(h).Count(at(tzSH, "2024-03-04 00:00"), at(tzSH, "2024-03-11 00:00")); got != 20 {
		t.Errorf("BarCount 1h = %d, want 20", got)
	}
	if got := c.Bind(60_000).Count(at(tzSH, "2024-03-09 00:00"), at(tzSH, "2024-03-11 00:00")); got != 0 {
		t.Errorf("BarCount over a weekend = %d, want 0", got)
	}
	// 8 hourly bars back from Wednesday's open is Monday's open.
	if got := c.Bind(h).Back(at(tzSH, "2024-03-06 09:30"), 8); got != at(tzSH, "2024-03-04 09:30") {
		t.Errorf("BarsBack = %s", show(tzSH, got))
	}
	if !c.IsOpenAt(at(tzSH, "2024-03-05 10:00")) || c.IsOpenAt(at(tzSH, "2024-03-05 12:00")) || c.Full() {
		t.Error("IsOpenAt / Full")
	}
}

func TestGridNightSessionDailyLabel(t *testing.T) {
	c := cnFut(t, 1380)
	d := int64(d1) * 1000
	// Friday's night session belongs to Monday: the forming daily bar is labelled later than the timestamp.
	ts := at(tzSH, "2024-03-08 21:30")
	if got := c.Bind(d).Align(ts); got != at(tzSH, "2024-03-11 00:00") || got <= ts {
		t.Fatalf("Align 1d in the friday night session = %s", show(tzSH, got))
	}
	if got := c.Bind(d).BarEnd(at(tzSH, "2024-03-11 00:00")); got != at(tzSH, "2024-03-11 15:00") {
		t.Fatalf("BarEnd of monday = %s", show(tzSH, got))
	}
	// Between friday's close and the night session friday is closed and monday has not begun.
	if got := c.Bind(d).Align(at(tzSH, "2024-03-08 16:00")); got != at(tzSH, "2024-03-11 00:00") {
		t.Fatalf("Align 1d after friday's close = %s", show(tzSH, got))
	}
}

func TestGridFallsBackOutsideCoverage(t *testing.T) {
	c := aShare(t)
	h := int64(h1) * 1000
	for _, ts := range []int64{at(tzSH, "2023-06-01 10:10"), at(tzSH, "2025-06-02 10:10")} {
		if got := c.Bind(h).Align(ts); got != oldAlign(h, ts) {
			t.Errorf("Align outside coverage = %d, want the epoch grid %d", got, oldAlign(h, ts))
		}
		if got := c.Bind(h).BarEnd(oldAlign(h, ts)); got != oldAlign(h, ts)+h {
			t.Errorf("BarEnd outside coverage = %d", got)
		}
		if got := c.Bind(h).Back(ts, 3); got != oldAlign(h, ts)-3*h {
			t.Errorf("BarsBack outside coverage = %d", got)
		}
	}
	if got := c.Bind(h).Count(at(tzSH, "2025-06-02 00:00"), at(tzSH, "2025-06-03 00:00")); got != 24 {
		t.Errorf("BarCount outside coverage = %d, want the fixed-length 24", got)
	}
}

func TestHolidaysKnown(t *testing.T) {
	if !aShare(t).HolidaysKnown() {
		t.Error("a template with a holiday list knows its holidays")
	}
	spec := TemplateSpec{Sessions: []Template{{Kind: KindRegular, Start: 570, End: 900}}, TZ: tzSH, From: 20240101, To: 20240131}
	if mustTpl(t, spec, nil).HolidaysKnown() {
		t.Error("a template without holidays does not know them")
	}
	days, _ := ExpandTemplates(spec)
	c, err := New(days, tzSH, &Options{HolidaysUnknown: true})
	if err != nil || c.HolidaysKnown() {
		t.Errorf("Options.HolidaysUnknown: %v", err)
	}
}

func TestGridNoAllocs(t *testing.T) {
	c := aShare(t)
	h := int64(h1) * 1000
	ts := at(tzSH, "2024-03-05 10:45")
	c.Bind(h).Align(ts)
	if n := testing.AllocsPerRun(100, func() {
		s := c.Bind(h).Align(ts)
		_ = c.Bind(h).BarEnd(s)
		_ = c.Bind(h).Next(s)
		_ = c.Bind(h).Count(s, s+10*h)
		_ = FullDay.Bind(h).Align(ts)
	}); n != 0 {
		t.Fatalf("grid helpers allocate: %v", n)
	}
}

func BenchmarkGridAlignFullDay(b *testing.B) {
	var sink int64
	g := FullDay.Bind(3600_000)
	for i := 0; i < b.N; i++ {
		sink += g.Align(1_700_000_000_000 + int64(i)*60_000)
	}
	_ = sink
}

func BenchmarkGridAlignSession(b *testing.B) {
	c := aShare(b)
	base := at(tzSH, "2024-03-05 09:30")
	g := c.Bind(3600_000)
	g.Align(base)
	var sink int64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sink += g.Align(base + int64(i%120)*60_000)
	}
	_ = sink
}

func TestGridClosedRangesAndDays(t *testing.T) {
	c := aShare(t)
	got := c.ClosedRanges(at(tzSH, "2024-03-08 10:00"), at(tzSH, "2024-03-11 10:00"))
	want := [][2]string{{"2024-03-08 11:30", "2024-03-08 13:00"}, {"2024-03-08 15:00", "2024-03-11 09:30"}}
	if len(got) != len(want) {
		t.Fatalf("ClosedRanges = %v", got)
	}
	for i, w := range want {
		if got[i][0] != at(tzSH, w[0]) || got[i][1] != at(tzSH, w[1]) {
			t.Errorf("closed range %d = %s..%s, want %v", i, show(tzSH, got[i][0]), show(tzSH, got[i][1]), w)
		}
	}
	if FullDay.ClosedRanges(0, 1e12) != nil {
		t.Error("FullDay has no closed ranges")
	}
	if got, ok := c.NextClose(at(tzSH, "2024-03-08 10:00")); !ok || got != at(tzSH, "2024-03-08 11:30") {
		t.Errorf("NextClose = %s", show(tzSH, got))
	}
	if got, ok := c.NextClose(at(tzSH, "2024-03-08 12:00")); !ok || got != at(tzSH, "2024-03-08 15:00") {
		t.Errorf("NextClose in the break = %s", show(tzSH, got))
	}
	m := int64(60_000)
	if got := c.Bind(m).First(at(tzSH, "2024-03-08 11:45")); got != at(tzSH, "2024-03-08 13:00") {
		t.Errorf("FirstBar in the break = %s", show(tzSH, got))
	}
	if got := c.Bind(m).First(at(tzSH, "2024-03-08 10:00:30")); got != at(tzSH, "2024-03-08 10:01") {
		t.Errorf("FirstBar inside a bar = %s", show(tzSH, got))
	}
	if got := c.Bind(m).First(at(tzSH, "2024-03-08 10:01")); got != at(tzSH, "2024-03-08 10:01") {
		t.Errorf("FirstBar on a label = %s", show(tzSH, got))
	}
	if got := FullDay.Bind(m).First(1_700_000_030_000); got != 1_700_000_040_000-(1_700_000_040_000%m)+m && got%m != 0 {
		t.Errorf("FirstBar FullDay = %d", got)
	}
	open, cls, ok := c.Bind(m).DayOf(at(tzSH, "2024-03-08 13:10"))
	if !ok || open != at(tzSH, "2024-03-08 09:30") || cls != at(tzSH, "2024-03-08 15:00") {
		t.Errorf("DayOf = %s..%s %v", show(tzSH, open), show(tzSH, cls), ok)
	}
	// The night session belongs to the next trading day.
	f := cnFut(t, 1380)
	open, cls, ok = f.Bind(m).DayOf(at(tzSH, "2024-03-08 21:10"))
	if !ok || open != at(tzSH, "2024-03-08 21:00") || cls != at(tzSH, "2024-03-11 15:00") {
		t.Errorf("DayOf night = %s..%s %v", show(tzSH, open), show(tzSH, cls), ok)
	}
}

func TestSlot(t *testing.T) {
	c := aShare(t)
	h, m := int64(h1)*1000, int64(60_000)
	// A regular row.
	s, e := c.Bind(h).Slot(0, at(tzSH, "2024-03-08 10:29"))
	if s != at(tzSH, "2024-03-08 09:30") || e != at(tzSH, "2024-03-08 10:30") {
		t.Errorf("Slot = %s..%s", show(tzSH, s), show(tzSH, e))
	}
	if c.Bind(h).SlotDone(c.Bind(m), 0, at(tzSH, "2024-03-08 10:28"), s) || !c.Bind(h).SlotDone(c.Bind(m), 0, at(tzSH, "2024-03-08 10:29"), s) {
		t.Error("SlotDone: only the last minute closes the hour")
	}
	// A closing print stamped with the session end joins the bar that closes there; an opening auction stamped
	// before the open joins the first bar.
	if s, _ = c.Bind(h).Slot(0, at(tzSH, "2024-03-08 15:00")); s != at(tzSH, "2024-03-08 14:00") {
		t.Errorf("closing print slot = %s", show(tzSH, s))
	}
	if s, _ = c.Bind(h).Slot(0, at(tzSH, "2024-03-08 09:25")); s != at(tzSH, "2024-03-08 09:30") {
		t.Errorf("opening auction slot = %s", show(tzSH, s))
	}
	// Daily: the last minute of the day closes the daily bar, and the bar ends at the real close.
	d := int64(d1) * 1000
	s, e = c.Bind(d).Slot(0, at(tzSH, "2024-03-08 14:59"))
	if s != at(tzSH, "2024-03-08 00:00") || e != at(tzSH, "2024-03-08 15:00") || !c.Bind(d).SlotDone(c.Bind(m), 0, at(tzSH, "2024-03-08 14:59"), s) {
		t.Errorf("daily slot = %s..%s", show(tzSH, s), show(tzSH, e))
	}
	// FullDay is the epoch formula, pre-fire shift included.
	for _, shift := range []int64{0, 360_000} {
		ts := int64(1_700_000_123_000)
		s, e = FullDay.Bind(h).Slot(shift, ts)
		if s != oldAlign(h, ts+shift) || e != s+h {
			t.Errorf("FullDay Slot shift %d = %d..%d", shift, s, e)
		}
		if got, want := FullDay.Bind(h).SlotDone(FullDay.Bind(m), shift, ts, s), oldAlign(h, ts+m+shift) > s; got != want {
			t.Errorf("FullDay SlotDone shift %d = %v", shift, got)
		}
	}
}

func TestDayLabel(t *testing.T) {
	utc := func(s string) int64 { return at("UTC", s) }
	sh, ny, fut := aShare(t), us(t), cnFut(t, 1380)
	cases := []struct {
		name string
		c    *Calendar
		tz   string
		ts   int64
		want string // "" = not a trading day
	}{
		{"asia: utc midnight of the date", sh, tzSH, utc("2024-03-05 00:00"), "2024-03-05 00:00"},
		{"asia: local midnight", sh, tzSH, at(tzSH, "2024-03-05 00:00"), "2024-03-05 00:00"},
		{"asia: session open", sh, tzSH, at(tzSH, "2024-03-05 09:30"), "2024-03-05 00:00"},
		{"us: utc midnight of the date is the previous local evening", ny, tzNY, utc("2024-03-05 00:00"), "2024-03-05 00:00"},
		{"us: local midnight", ny, tzNY, at(tzNY, "2024-03-05 00:00"), "2024-03-05 00:00"},
		{"us: session open", ny, tzNY, at(tzNY, "2024-03-05 09:30"), "2024-03-05 00:00"},
		{"us: after the dst change", ny, tzNY, utc("2024-03-11 00:00"), "2024-03-11 00:00"},
		{"futures: utc midnight of monday, whose night session began on friday", fut, tzSH, utc("2024-03-11 00:00"), "2024-03-11 00:00"},
		{"a saturday is no trading day", sh, tzSH, utc("2024-03-09 00:00"), ""},
		{"a holiday is no trading day", ny, tzNY, utc("2024-07-04 00:00"), ""},
	}
	for _, tc := range cases {
		got, ok := tc.c.DayLabel(tc.ts)
		if tc.want == "" {
			if ok {
				t.Errorf("%s: DayLabel = %s, want none", tc.name, show(tc.tz, got))
			}
			continue
		}
		if !ok || got != at(tc.tz, tc.want) {
			t.Errorf("%s: DayLabel = %s ok=%v, want %s", tc.name, show(tc.tz, got), ok, tc.want)
		}
	}
	if got, ok := FullDay.DayLabel(123); !ok || got != 123 {
		t.Error("FullDay keeps the timestamp")
	}
}

func TestBarsAhead(t *testing.T) {
	c := aShare(t)
	h := int64(h1) * 1000
	// 4 hourly bars a day: the 6 bars from Friday 13:00 are Friday's last two and Monday's four.
	if got := c.Bind(h).Ahead(at(tzSH, "2024-03-08 13:00"), 6); got != at(tzSH, "2024-03-12 09:30") {
		t.Errorf("BarsAhead = %s", show(tzSH, got))
	}
	if got := c.Bind(h).Ahead(at(tzSH, "2024-03-08 12:00"), 0); got != at(tzSH, "2024-03-08 13:00") {
		t.Errorf("BarsAhead 0 = %s", show(tzSH, got))
	}
	if got := c.Bind(int64(d1)*1000).Ahead(at(tzSH, "2024-03-08 00:00"), 2); got != at(tzSH, "2024-03-12 00:00") {
		t.Errorf("BarsAhead 1d = %s", show(tzSH, got))
	}
	for _, cal := range []*Calendar{nil, FullDay} {
		if got := cal.Bind(h).Ahead(1_700_000_000_000, 5); got != oldAlign(h, 1_700_000_000_000)+6*h {
			t.Errorf("FullDay BarsAhead = %d", got)
		}
		if got := cal.Bind(h).Ahead(oldAlign(h, 1_700_000_000_000), 5); got != oldAlign(h, 1_700_000_000_000)+5*h {
			t.Errorf("FullDay BarsAhead on a label = %d", got)
		}
	}
}

func TestBarOpen(t *testing.T) {
	night, err := NewFromTemplates(TemplateSpec{
		TZ: tzSH, From: 20240304, To: 20240322,
		Sessions: []Template{
			{Kind: KindNight, Start: 21 * 60, End: 23 * 60},
			{Kind: KindRegular, Start: 9 * 60, End: 15 * 60},
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	day, week := int64(d1)*1000, int64(7*d1)*1000
	// Tuesday opens with Monday's night session, Monday (and its week) with Friday's.
	if got := night.Bind(day).Open(at(tzSH, "2024-03-12 00:00")); got != at(tzSH, "2024-03-11 21:00") {
		t.Errorf("daily open = %s", show(tzSH, got))
	}
	if got := night.Bind(day).Open(at(tzSH, "2024-03-11 00:00")); got != at(tzSH, "2024-03-08 21:00") {
		t.Errorf("monday open = %s", show(tzSH, got))
	}
	if got := night.Bind(week).Open(at(tzSH, "2024-03-11 00:00")); got != at(tzSH, "2024-03-08 21:00") {
		t.Errorf("weekly open = %s", show(tzSH, got))
	}
	c := aShare(t)
	// Without a night session a day opens after its label.
	if got := c.Bind(day).Open(at(tzSH, "2024-03-11 00:00")); got != at(tzSH, "2024-03-11 00:00") {
		t.Errorf("a-share daily open = %s", show(tzSH, got))
	}
	if got := c.Bind(int64(h1) * 1000).Open(at(tzSH, "2024-03-11 13:00")); got != at(tzSH, "2024-03-11 13:00") {
		t.Errorf("intraday open = %s", show(tzSH, got))
	}
	for _, cal := range []*Calendar{nil, FullDay} {
		if got := cal.Bind(day).Open(1_700_006_400_000); got != 1_700_006_400_000 {
			t.Errorf("FullDay open = %d", got)
		}
	}
}

func TestClosesAt(t *testing.T) {
	c := aShare(t)
	h, day := int64(h1)*1000, int64(d1)*1000
	for text, want := range map[string]bool{
		"2024-03-11 10:30": true, "2024-03-11 11:30": true, "2024-03-11 14:00": true, "2024-03-11 15:00": true,
		"2024-03-11 11:00": false, "2024-03-11 12:00": false, "2024-03-11 13:00": false, "2024-03-10 15:00": false,
	} {
		if got := c.Bind(h).ClosesAt(at(tzSH, text)); got != want {
			t.Errorf("1h ClosesAt(%s) = %v, want %v", text, got, want)
		}
	}
	for text, want := range map[string]bool{
		"2024-03-11 15:00": true, "2024-03-12 00:00": false, "2024-03-11 11:30": false, "2024-03-09 15:00": false,
	} {
		if got := c.Bind(day).ClosesAt(at(tzSH, text)); got != want {
			t.Errorf("1d ClosesAt(%s) = %v, want %v", text, got, want)
		}
	}
	for _, cal := range []*Calendar{nil, FullDay} {
		for _, tf := range []int64{60_000, h, day, 3 * day, 7 * day} {
			base := oldAlign(tf, 1_700_000_000_000)
			if !cal.Bind(tf).ClosesAt(base) || cal.Bind(tf).ClosesAt(base+1000) {
				t.Errorf("FullDay ClosesAt tf=%d", tf)
			}
		}
	}
}

func TestTradingDayScheduling(t *testing.T) {
	const tz = "Asia/Shanghai"
	days, err := ExpandTemplates(TemplateSpec{
		TZ: tz, From: 20240301, To: 20240331, Holidays: []int32{20240312}, EarlyClose: map[int32]int{20240313: 11*60 + 30},
		Sessions: []Template{
			{Kind: KindNight, Start: 21 * 60, End: 23 * 60},
			{Kind: KindRegular, Start: 9 * 60, End: 11*60 + 30},
			{Kind: KindRegular, Start: 13*60 + 30, End: 15 * 60},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cal, err := New(days, tz, &Options{From: 20240301, To: 20240331})
	if err != nil {
		t.Fatal(err)
	}
	loc, _ := time.LoadLocation(tz)
	at := func(text string) int64 {
		ts, err := time.ParseInLocation("2006-01-02 15:04", text, loc)
		if err != nil {
			t.Fatal(err)
		}
		return ts.UnixMilli()
	}
	const minute = int64(60_000)
	cases := []struct {
		at          string
		ok          bool
		open, close string
	}{
		{"2024-03-07 21:00", true, "2024-03-07 21:00", "2024-03-08 15:00"}, // the night session opens Friday's day
		{"2024-03-08 02:00", true, "2024-03-07 21:00", "2024-03-08 15:00"}, // between night and day
		{"2024-03-08 12:00", true, "2024-03-07 21:00", "2024-03-08 15:00"}, // lunch break
		{"2024-03-08 15:00", true, "2024-03-07 21:00", "2024-03-08 15:00"}, // the close belongs to the day
		{"2024-03-08 15:01", false, "", ""},
		{"2024-03-08 21:00", true, "2024-03-08 21:00", "2024-03-11 15:00"}, // Friday night is Monday's
		{"2024-03-09 12:00", true, "2024-03-08 21:00", "2024-03-11 15:00"},
		{"2024-03-12 10:00", false, "", ""},                                // holiday
		{"2024-03-13 10:00", true, "2024-03-13 09:00", "2024-03-13 11:30"}, // half day closes early
		{"2024-03-13 14:00", false, "", ""},
	}
	for _, c := range cases {
		open, closeMS, ok := cal.TradingDayAt(at(c.at))
		if ok != c.ok || (ok && (open != at(c.open) || closeMS != at(c.close))) {
			t.Errorf("%s: day = %d..%d %v, want %s..%s %v", c.at, open, closeMS, ok, c.open, c.close, c.ok)
		}
	}
	if since, ok := cal.SinceOpen(at("2024-03-13 09:10")); !ok || since != 10*minute {
		t.Errorf("since open = %d %v", since, ok)
	}
	if left, ok := cal.ToClose(at("2024-03-13 11:25")); !ok || left != 5*minute {
		t.Errorf("to the early close = %d %v", left, ok)
	}
	if left, ok := cal.ToClose(at("2024-03-08 14:45")); !ok || left != 15*minute {
		t.Errorf("to close = %d %v", left, ok)
	}
	for _, full := range []*Calendar{nil, FullDay} {
		if _, ok := full.SinceOpen(at("2024-03-08 10:00")); ok {
			t.Error("an always-open calendar has no open")
		}
		if _, ok := full.ToClose(at("2024-03-08 10:00")); ok {
			t.Error("an always-open calendar has no close")
		}
	}
}
