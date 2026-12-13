package orders

import (
	"testing"
	"time"

	"github.com/banbox/banbot/market/calendar"
)

func gapTestCalendar(t *testing.T, known bool, holidays ...int32) *calendar.Calendar {
	t.Helper()
	spec := calendar.TemplateSpec{
		TZ: "Asia/Shanghai", From: 20240101, To: 20241231, Holidays: holidays,
		Sessions: []calendar.Template{
			{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60},
		},
	}
	days, err := calendar.ExpandTemplates(spec)
	if err != nil {
		t.Fatal(err)
	}
	opts := &calendar.Options{From: spec.From, To: spec.To}
	if !known {
		opts.HolidaysUnknown = true
	}
	cal, err := calendar.New(days, spec.TZ, opts)
	if err != nil {
		t.Fatal(err)
	}
	if cal.HolidaysKnown() != known {
		t.Fatalf("HolidaysKnown = %v, want %v", cal.HolidaysKnown(), known)
	}
	return cal
}

// The backtest gap guard counts only the bars the calendar expects: a lunch break, a night, a weekend or a
// holiday never trips it, missing bars inside sessions do, and a calendar that does not know the holidays
// tolerates whole missing days.
func TestBarGapGuardCountsOnlyInSessionBars(t *testing.T) {
	const minute, hour, day = int64(60_000), int64(3600_000), int64(86400_000)
	loc, _ := time.LoadLocation("Asia/Shanghai")
	at := func(text string) int64 {
		ts, err := time.ParseInLocation("2006-01-02 15:04", text, loc)
		if err != nil {
			t.Fatal(err)
		}
		return ts.UnixMilli()
	}
	// 2024-04-04 and 04-05 are holidays, 04-06/07 the weekend.
	known := gapTestCalendar(t, true, 20240404, 20240405)
	template := gapTestCalendar(t, false)
	cases := []struct {
		name     string
		cal      *calendar.Calendar
		prevStop string // end of the last bar received
		cur      string // label of the new bar
		tf       int64
		bars     int
		minHours float64
		miss     int64
		hit      bool
	}{
		{"consecutive bars", known, "2024-04-02 10:00", "2024-04-02 10:00", minute, 3, 1, 0, false},
		{"lunch break", known, "2024-04-02 11:30", "2024-04-02 13:00", minute, 3, 1, 0, false},
		{"night", known, "2024-04-02 15:00", "2024-04-03 09:30", minute, 3, 1, 0, false},
		{"weekend and holidays, four closed days", known, "2024-04-03 15:00", "2024-04-08 09:30", minute, 3, 1, 0, false},
		{"hourly bars over the weekend", known, "2024-04-03 15:00", "2024-04-08 09:30", hour, 3, 1, 0, false},
		{"daily bars over the holiday", known, "2024-04-03 15:00", "2024-04-08 00:00", day, 3, 1, 0, false},
		{"in-session hole below min hours", known, "2024-04-02 10:00", "2024-04-02 10:30", minute, 3, 1, 30 * minute, false},
		{"in-session hole", known, "2024-04-02 10:00", "2024-04-02 14:00", minute, 3, 1, 150 * minute, true},
		{"hole across a night", known, "2024-04-02 14:00", "2024-04-03 10:30", minute, 3, 1, 120 * minute, true},
		{"missing trading day on a provider calendar", known, "2024-04-01 15:00", "2024-04-03 09:30", minute, 3, 1, 240 * minute, true},
		{"missing daily bars on a provider calendar", known, "2024-03-22 15:00", "2024-04-01 00:00", day, 3, 1, 5 * day, true},
		{"missing trading day on a template calendar", template, "2024-04-03 15:00", "2024-04-08 09:30", minute, 3, 1, 0, false},
		{"in-session hole on a template calendar", template, "2024-04-02 10:00", "2024-04-02 14:00", minute, 3, 1, 150 * minute, true},
		{"missing daily bars on a template calendar", template, "2024-03-22 15:00", "2024-04-01 00:00", day, 3, 1, 0, false},
		{"guard disabled", known, "2024-04-02 10:00", "2024-04-02 14:00", minute, 0, 1, 0, false},
	}
	for _, c := range cases {
		miss, hit := BarGapExceededOn(c.cal, at(c.prevStop), at(c.cur), c.tf, c.bars, c.minHours)
		if hit != c.hit || miss != c.miss {
			t.Errorf("%s: miss=%d hit=%v, want miss=%d hit=%v", c.name, miss, hit, c.miss, c.hit)
		}
	}
	// Around the clock the guard is the wall-clock formula, with and without a calendar handle.
	for _, cal := range []*calendar.Calendar{nil, calendar.FullDay} {
		prev, cur := at("2024-04-03 15:00"), at("2024-04-08 09:30")
		miss, hit := BarGapExceededOn(cal, prev, cur, minute, 3, 1)
		wantMiss, wantHit := BarGapExceeded(prev, cur, minute, 3, 1)
		if miss != wantMiss || hit != wantHit || !hit {
			t.Fatalf("round the clock: miss=%d hit=%v, want %d %v", miss, hit, wantMiss, wantHit)
		}
	}
}
