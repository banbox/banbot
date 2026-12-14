package kit

import (
	"testing"
	"time"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/strat"

	ta "github.com/banbox/banta"
)

// sessionHubCalendar is the XSHG calendar (09:30-11:30, 13:00-15:00 Asia/Shanghai) with one listed stock.
func sessionHubCalendar(t *testing.T) (*ormCatalog.Catalog, *orm.Instrument, func(string) int64) {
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
	catalog := ormCatalog.NewCatalog()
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

func TestMinutesFromOpenAndToClose(t *testing.T) {
	_, stock, at := sessionHubCalendar(t)
	job := &strat.StratJob{Ins: stock, Env: &ta.BarEnv{TimeStop: at("2024-03-08 10:00")}}
	if m, ok := MinutesSinceOpen(job); !ok || m != 30 {
		t.Fatalf("minutes since open = %v %v, want 30", m, ok)
	}
	if m, ok := MinutesToClose(job); !ok || m != 300 {
		t.Fatalf("minutes to close = %v %v, want 300", m, ok)
	}
	job.Env.TimeStop = at("2024-03-08 15:00")
	if m, ok := MinutesToClose(job); !ok || m != 0 {
		t.Fatalf("closing bar: minutes to close = %v %v", m, ok)
	}
	job.Env.TimeStop = at("2024-03-09 10:00")
	if _, ok := MinutesSinceOpen(job); ok {
		t.Fatal("Saturday is not a trading day")
	}
	coin := &strat.StratJob{Ins: &orm.Instrument{ID: 12, Symbol: "BTC/USDT"}, Env: &ta.BarEnv{TimeStop: at("2024-03-08 10:00")}}
	if _, ok := MinutesSinceOpen(coin); ok || !coin.Facts().Cal().Full() {
		t.Fatal("a round-the-clock market has no open")
	}
}
