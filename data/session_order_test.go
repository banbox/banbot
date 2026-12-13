package data

import (
	"sort"
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/orm"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg"
)

func sessionTestMS(t *testing.T, tz, text string) int64 {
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

// sessionTestSeries builds the bars of tfMS a calendar expects in [startMS, endMS) by resampling 1m bars, so
// TimeMS and EndMS are what the read paths produce.
func sessionTestSeries(t *testing.T, exs *orm.Instrument, cal *calendar.Calendar, tf string, tfMS, startMS, endMS int64) []*orm.DataSeries {
	t.Helper()
	const minute = int64(60000)
	var bars []*banexg.Kline
	for label := cal.FirstBar(minute, startMS); label < endMS; label = cal.NextBar(minute, label) {
		bars = append(bars, &banexg.Kline{Time: label, Open: 1, High: 2, Low: 1, Close: 2, Volume: 1})
	}
	rows, _, err := orm.ResampleDataSeries(exs, tf, ormSeries.KLinesToSeries(exs, "1m", bars, nil, false, true), nil, tfMS, 0, minute, cal, false)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// Events of several instruments and timeframes are replayed in the order of their EndMS: a bar is never
// visible before it is complete. The daily bar of a session market is labelled with its local midnight, which
// is earlier than every bar of that day, yet it is delivered at the close, after the round-the-clock bars that
// ended before. Bars ending at the same instant keep the BarPriority order.
func TestReplayOrdersEventsByEndMSAcrossMarkets(t *testing.T) {
	const hour, day = int64(3600_000), int64(86400_000)
	const tz = "Asia/Shanghai"
	cal := sessionTestAShare(t)
	stock := &orm.Instrument{ID: 1, Scope: "XSHG", Kind: orm.KindSpot, Symbol: "600000", CalendarID: "XSHG"}
	coin := &orm.Instrument{ID: 2, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT"}
	start, end := sessionTestMS(t, tz, "2024-03-08 00:00"), sessionTestMS(t, tz, "2024-03-12 00:00")
	series := map[string][]*orm.DataSeries{
		"stock_1h": sessionTestSeries(t, stock, cal, "1h", hour, start, end),
		"stock_1d": sessionTestSeries(t, stock, cal, "1d", day, start, end),
		"coin_1h":  sessionTestSeries(t, coin, calendar.FullDay, "1h", hour, start, end),
	}
	if len(series["stock_1h"]) != 8 || len(series["stock_1d"]) != 2 || len(series["coin_1h"]) != 96 {
		t.Fatalf("bars: %d %d %d", len(series["stock_1h"]), len(series["stock_1d"]), len(series["coin_1h"]))
	}
	// The loader of a stored series advances by the end of its rows.
	loader := &TfSeriesLoader{Instrument: stock, Timeframe: "1d", TFMSecs: day, caches: series["stock_1d"], rowIdx: 0}
	loader.SetNext()
	if loader.nextMS != series["stock_1d"][1].EndMS || loader.nextMS != sessionTestMS(t, tz, "2024-03-11 15:00") {
		t.Fatalf("loader is due at %d, want the end of the daily bar", loader.nextMS)
	}

	deps := barOrderTestDeps(true, 3)
	var runs []histFeederBatch
	symbols := map[string]string{"stock_1h": stock.Symbol, "stock_1d": stock.Symbol, "coin_1h": coin.Symbol}
	rowOf := map[string]map[int64]*orm.DataSeries{}
	var feeders []IHistFeeder
	for _, name := range []string{"stock_1d", "coin_1h", "stock_1h"} {
		times := make([]int64, 0, len(series[name]))
		rowOf[name] = map[int64]*orm.DataSeries{}
		for _, row := range series[name] {
			times = append(times, row.EndMS)
			rowOf[name][row.EndMS] = row
		}
		feeders = append(feeders, &stubHistFeeder{name: name, symbol: symbols[name], times: times, runs: &runs})
	}
	if err := RunHistFeeders(deps, func() []IHistFeeder { return feeders }, make(chan int, 1), nil); err != nil {
		t.Fatal(err)
	}
	if len(runs) != 8+2+96 {
		t.Fatalf("%d events, want %d", len(runs), 8+2+96)
	}
	if !sort.SliceIsSorted(runs, func(i, j int) bool { return runs[i].timeMS < runs[j].timeMS }) {
		t.Fatal("events are not ordered by EndMS")
	}
	pos := func(name string, endMS int64) int {
		for i, run := range runs {
			if run.symbol == name && run.timeMS == endMS {
				return i
			}
		}
		t.Fatalf("no %s event ending at %d", name, endMS)
		return -1
	}
	closeMS := sessionTestMS(t, tz, "2024-03-08 15:00")
	daily := rowOf["stock_1d"][closeMS]
	if daily == nil || daily.TimeMS != start {
		t.Fatalf("Friday's daily bar = %+v, want label %d ending at the close", daily, start)
	}
	dailyAt := pos("stock_1d", closeMS)
	for _, run := range runs[:dailyAt] {
		if run.timeMS > closeMS {
			t.Fatalf("%s ending at %d was delivered before the daily bar ending at %d", run.symbol, run.timeMS, closeMS)
		}
	}
	// Every bar that started after the daily label but ended before the close comes first: 14 hourly coin bars
	// (00:00-14:00 local) and three of the four hourly stock bars.
	early := 0
	for _, run := range runs[:dailyAt] {
		if row := rowOf[run.symbol][run.timeMS]; row != nil && row.TimeMS >= daily.TimeMS && run.timeMS < closeMS {
			early++
		}
	}
	if early != 14+3 {
		t.Fatalf("%d later-starting bars precede the daily bar, want 17", early)
	}
	// At the close three bars end together: the daily bar, the last hourly stock bar and a coin bar. Different
	// symbols are ordered by BarPriority, the two timeframes of one symbol by their feeder order.
	coinAt, hourAt := pos("coin_1h", closeMS), pos("stock_1h", closeMS)
	stockFirst := BarPriority(closeMS, stock.Symbol, 3) < BarPriority(closeMS, coin.Symbol, 3)
	if (dailyAt < coinAt) != stockFirst || (hourAt < coinAt) != stockFirst {
		t.Fatalf("tie at the close ignores BarPriority: daily=%d hour=%d coin=%d stockFirst=%v", dailyAt, hourAt, coinAt, stockFirst)
	}
	if dailyAt > hourAt {
		t.Fatalf("same-symbol tie: daily=%d hour=%d, want the feeder order", dailyAt, hourAt)
	}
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
		if got, secs := coarseTimeframe(c.cal, c.minSecs); got != c.want || (got == "1d") != (secs == 86400) {
			t.Errorf("coarse timeframe (full=%v, min=%d) = %s/%d, want %s", c.cal.Full(), c.minSecs, got, secs, c.want)
		}
	}
	if tf, ms := coarseStoredTimeframe(cal); tf != "1d" || ms != 86400_000 {
		t.Errorf("stored coarse timeframe of a session calendar = %s/%d", tf, ms)
	}
	if tf, ms := coarseStoredTimeframe(nil); tf != "1h" || ms != 3600_000 {
		t.Errorf("stored coarse timeframe around the clock = %s/%d", tf, ms)
	}
}
