package common

import (
	"testing"
	"time"

	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
)

// A closed market is not overdue, and one that expects a bar much later does not hide a silent feed.
func TestLaggingFeedFollowsEachInstrumentsCalendar(t *testing.T) {
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: "America/New_York", From: 20240101, To: 20241231,
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 960}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	stock := catalogtest.TestBindCalendar(catalog.NewCatalogForVenue("v"), &orm.Instrument{ID: 9, Scope: "v", Symbol: "AAPL", Kind: orm.KindSpot}, "ZZ", cal)
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	fri := time.Date(2024, 3, 8, 16, 0, 0, 0, ny).UnixMilli()
	now := fri
	m := &DashboardMarket{NowMS: func() int64 { return now }}
	bar := func(sid int32, ins *orm.Instrument, tfSecs int, end int64) {
		m.Observe(&spider.SeriesMsg{Sid: sid, NotifySeries: spider.NotifySeries{TFSecs: tfSecs, Rows: []*orm.DataSeries{
			{Sid: sid, Ins: ins, TimeMS: end - int64(tfSecs)*1000, EndMS: end, Closed: true}}}})
	}
	bar(9, stock, 60, fri)
	now = fri + 24*3600_000
	lag, ok := m.Lagging(now, nil)
	if !ok || lag.ExpectedMS <= now || lag.BarMS != fri {
		t.Fatalf("a closed market: %+v %v, now %d", lag, ok, now)
	}
	bar(1, &orm.Instrument{ID: 1, Symbol: "BTC", Kind: orm.KindSpot}, 60, fri+3600_000)
	bar(2, &orm.Instrument{ID: 2, Symbol: "ETH", Kind: orm.KindSpot}, 3600, fri+22*3600_000)
	// BTC is 23h of 1m bars behind, ETH 2h of 1h bars
	lag, _ = m.Lagging(now, nil)
	if lag.Symbol != "BTC" || lag.ExpectedMS != fri+3600_000 || lag.PeriodMS != 60_000 {
		t.Fatalf("lagging = %+v", lag)
	}
	// an instrument no job trades any more is not waited for
	if lag, _ = m.Lagging(now, map[string]bool{"ETH": true, "AAPL": true}); lag.Symbol != "ETH" {
		t.Fatalf("tracked lagging = %+v", lag)
	}
}
