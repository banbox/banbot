package strat

import (
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/orm"
	ta "github.com/banbox/banta"
)

func sessionHubCalendar(t *testing.T) (*orm.Catalog, *orm.Instrument, func(string) int64) {
	t.Helper()
	const tz = "Asia/Shanghai"
	days, err := calendar.ExpandTemplates(calendar.TemplateSpec{
		TZ: tz, From: 20240301, To: 20240331,
		Sessions: []calendar.Template{
			{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cal, err := calendar.New(days, tz, &calendar.Options{From: 20240301, To: 20240331})
	if err != nil {
		t.Fatal(err)
	}
	catalog := orm.NewCatalog()
	catalog.Calendars().Set("XSHG", cal)
	catalog.Cache(&orm.Instrument{ID: 11, Scope: "XSHG", Kind: orm.KindSpot, Symbol: "600000", CalendarID: "XSHG"})
	loc, _ := time.LoadLocation(tz)
	return catalog, catalog.BySID(11), func(text string) int64 {
		ts, err := time.ParseInLocation("2006-01-02 15:04", text, loc)
		if err != nil {
			t.Fatal(err)
		}
		return ts.UnixMilli()
	}
}

// Readiness of a session-calendar stream follows its calendar: the hourly bar 10:30-11:30 closes at 11:30, not
// on the epoch hour, and the daily bar closes at 15:00; a round-the-clock stream keeps the epoch grid.
func TestDataHubAllReadyFollowsSessionCalendar(t *testing.T) {
	_, stock, at := sessionHubCalendar(t)
	coin := &orm.Instrument{ID: 12, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	hub := NewDataHub()
	hub.Configure([]*DataSub{
		{Source: "kline", Ins: stock, TimeFrame: "1h"},
		{Source: "kline", Ins: stock, TimeFrame: "1d"},
		{Source: "kline", Ins: coin, TimeFrame: "1h"},
	})
	set := func(ins *orm.Instrument, tf, start, end string) {
		hub.Set(&orm.DataSeries{Source: "kline", Sid: ins.ID, Ins: ins, TimeFrame: tf, TimeMS: at(start), EndMS: at(end), Values: map[string]any{"close": 1.0}})
	}
	// 11:00 local is an epoch hour: only the coin closes a bar, the stock's hourly bar runs to 11:30.
	set(coin, "1h", "2024-03-08 10:00", "2024-03-08 11:00")
	if !hub.AllReady() {
		t.Fatal("the stock's hourly bar 10:30-11:30 must not block readiness at 11:00")
	}
	// 11:30: the stock's hourly bar closes; the coin has no bar ending now.
	set(stock, "1h", "2024-03-08 10:30", "2024-03-08 11:30")
	if !hub.AllReady() {
		t.Fatal("ready at 11:30 with the stock's hourly bar")
	}
	// 15:00: the hourly bars of both and the stock's daily bar close together.
	set(coin, "1h", "2024-03-08 14:00", "2024-03-08 15:00")
	if hub.AllReady() {
		t.Fatal("the stock's hourly and daily bars close at 15:00 and must block")
	}
	set(stock, "1h", "2024-03-08 14:00", "2024-03-08 15:00")
	if hub.AllReady() {
		t.Fatal("the daily bar closes at 15:00 and must block")
	}
	set(stock, "1d", "2024-03-08 00:00", "2024-03-08 15:00")
	if !hub.AllReady() {
		t.Fatal("all bars ending at 15:00 arrived")
	}
	// Midnight UTC (08:00 local) is where an epoch day would close: the stock's daily bar does not.
	set(coin, "1h", "2024-03-09 07:00", "2024-03-09 08:00")
	if !hub.AllReady() {
		t.Fatal("the stock's daily bar must not block at the epoch day boundary")
	}
}

func TestStratJobMinutesFromOpenAndToClose(t *testing.T) {
	_, stock, at := sessionHubCalendar(t)
	job := &StratJob{Ins: stock, Env: &ta.BarEnv{TimeStop: at("2024-03-08 10:00")}}
	if m, ok := job.MinutesSinceOpen(); !ok || m != 30 {
		t.Fatalf("minutes since open = %v %v, want 30", m, ok)
	}
	if m, ok := job.MinutesToClose(); !ok || m != 300 {
		t.Fatalf("minutes to close = %v %v, want 300", m, ok)
	}
	job.Env.TimeStop = at("2024-03-08 15:00")
	if m, ok := job.MinutesToClose(); !ok || m != 0 {
		t.Fatalf("closing bar: minutes to close = %v %v", m, ok)
	}
	job.Env.TimeStop = at("2024-03-09 10:00")
	if _, ok := job.MinutesSinceOpen(); ok {
		t.Fatal("Saturday is not a trading day")
	}
	coin := &StratJob{Ins: &orm.Instrument{ID: 12, Symbol: "BTC/USDT"}, Env: &ta.BarEnv{TimeStop: at("2024-03-08 10:00")}}
	if _, ok := coin.MinutesSinceOpen(); ok || !coin.Cal().Full() {
		t.Fatal("a round-the-clock market has no open")
	}
}
