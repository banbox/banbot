package ormtest

import (
	"testing"
	"time"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

const (
	TestMinMS  = int64(60_000)
	TestHourMS = 60 * TestMinMS
	TestDayMS  = 24 * TestHourMS
)

// testCalBars returns one bar per label of tfMS the calendar expects in [startMS, endMS): open = minutes since
// the epoch of the label, so every source bar is identifiable in an aggregated bar.
func TestCalBars(cal *calendar.Calendar, tfMS, startMS, endMS int64) []*banexg.Kline {
	var out []*banexg.Kline
	for label := cal.Bind(tfMS).First(startMS); label < endMS; label = cal.Bind(tfMS).Next(label) {
		price := float64(label / TestMinMS)
		out = append(out, &banexg.Kline{Time: label, Open: price, High: price + 2, Low: price - 2, Close: price + 1, Volume: 1})
	}
	return out
}

type TestAggBar struct {
	Start, End string
	Bars       float64
}

func TestAssertAgg(t *testing.T, tz, name string, rows []*orm.DataSeries, want []TestAggBar) {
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
		if show(row.TimeMS) != want[i].Start || show(row.EndMS) != want[i].End || vol != want[i].Bars {
			t.Errorf("%s bar %d = %s -> %s vol %v, want %s -> %s vol %v", name, i,
				show(row.TimeMS), show(row.EndMS), vol, want[i].Start, want[i].End, want[i].Bars)
		}
	}
}
