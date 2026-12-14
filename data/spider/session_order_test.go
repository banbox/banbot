package spider

import (
	"testing"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/market/calendar"
)

func sessionTestAShare(t *testing.T) *calendar.Calendar {
	t.Helper()
	days, err := calendar.ExpandTemplates(calendar.TemplateSpec{
		TZ: "Asia/Shanghai", From: 20240301, To: 20240331,
		Sessions: []calendar.Template{
			{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cal, err := calendar.New(days, "Asia/Shanghai", &calendar.Options{From: 20240301, To: 20240331})
	if err != nil {
		t.Fatal(err)
	}
	return cal
}

// The coarse loader of a feeder reads 1h around the clock and when intraday timeframes are subscribed, and 1d
// when a session-calendar instrument is only used with timeframes of a day or more.
func TestCoarseTimeframeByCalendar(t *testing.T) {
	cal := sessionTestAShare(t)
	for _, c := range []struct {
		cal     *calendar.Calendar
		minSecs int
		want    string
	}{
		{nil, 60, "1h"}, {calendar.FullDay, 86400, "1h"}, {calendar.FullDay, 604800, "1h"},
		{cal, 60, "1h"}, {cal, 3600, "1h"}, {cal, 14400, "1h"}, {cal, 86400, "1d"}, {cal, 604800, "1d"},
	} {
		if got, secs := data.CoarseTimeframe(c.cal, c.minSecs); got != c.want || (got == "1d") != (secs == 86400) {
			t.Errorf("coarse timeframe (full=%v, min=%d) = %s/%d, want %s", c.cal.Full(), c.minSecs, got, secs, c.want)
		}
	}
	if tf, ms := CoarseStoredTimeframe(cal); tf != "1d" || ms != 86400_000 {
		t.Errorf("stored coarse timeframe of a session calendar = %s/%d", tf, ms)
	}
	if tf, ms := CoarseStoredTimeframe(nil); tf != "1h" || ms != 3600_000 {
		t.Errorf("stored coarse timeframe around the clock = %s/%d", tf, ms)
	}
}
