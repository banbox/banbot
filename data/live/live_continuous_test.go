package live

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banexg/errs"
)

// recordFeeder records what the provider hands to a feeder.
type recordFeeder struct {
	*stubDataFeeder
	mu   sync.Mutex
	rows []*orm.DataSeries
}

func (f *recordFeeder) OnNewData(_ int64, rows []*orm.DataSeries) (bool, *errs.Error) {
	if f.onNewDataFn != nil {
		f.onNewDataFn()
	}
	f.mu.Lock()
	f.rows = append(f.rows, rows...)
	f.mu.Unlock()
	return true, nil
}

func (f *recordFeeder) got() []*orm.DataSeries {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.rows)
}

func contFixture() (*catalog.Catalog, *orm.Instrument, *orm.Instrument, *orm.Instrument) {
	mk := func(id int32, sym string, combined bool) *orm.Instrument {
		return &orm.Instrument{ID: id, Scope: "test", Kind: orm.KindFuture, Product: "ag", Symbol: sym, Base: "ag", Quote: "CNY", Combined: combined}
	}
	cont, a, b := mk(10, "ag888", true), mk(11, "ag2404", false), mk(12, "ag2405", false)
	return testSymbols(cont, a, b), cont, a, b
}

func seriesRow(sid int32, ms int64, closePx float64) *orm.DataSeries {
	return &orm.DataSeries{Sid: sid, TimeMS: ms, EndMS: ms + 60_000, TimeFrame: "1m", Closed: true,
		Values: map[string]any{"open": closePx, "high": closePx, "low": closePx, "close": closePx, "volume": 1.0}}
}

// A message of a contract goes to the feeder of the continuous instrument only for the rows whose time the roll
// table gives to that contract, relabelled; the old contract after its roll and the new one before it are dropped.
func TestContinuousRoutesRowsByRollTable(t *testing.T) {
	symbols, cont, a, b := contFixture()
	rollMS := int64(1_000_000)
	line := orm.NewFactorLine(cont.ID, []orm.AdjPoint{
		{StartMS: 0, Factor: 1, Share: 1, SubID: a.ID, Ins: a},
		{StartMS: rollMS, Factor: 0.98, Share: 1, SubID: b.ID, Ins: b},
	})
	feeder := &recordFeeder{stubDataFeeder: &stubDataFeeder{sid: cont.ID, symbol: cont.Symbol, states: []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60}}}}
	provider := &LiveProvider{Symbols: symbols, Deps: liveProviderTestDeps(), FeederSet: data.FeederSet{Holders: map[int32]data.IDataFeeder{cont.ID: feeder}}}
	provider.continuousJobs(cont, line, "1m", 0)

	// the wanted contracts: the one in effect and the one of the upcoming point
	route := provider.cont.get(cont.ID)
	if got := route.wanted(rollMS - 600_000); !got[a.ID] || !got[b.ID] {
		t.Fatalf("wanted before the roll: %v", got)
	}
	if got := route.wanted(rollMS + contGraceMS + 1); got[a.ID] || !got[b.ID] {
		t.Fatalf("wanted after the grace: %v", got)
	}
	if got := route.wanted(rollMS + 1); !got[a.ID] || !got[b.ID] {
		t.Fatalf("the old contract stays watched during the grace: %v", got)
	}

	handle := MakeOnSeriesMsg(provider)
	send := func(ins *orm.Instrument, rows ...*orm.DataSeries) {
		handle(&spider.SeriesMsg{Sid: ins.ID,
			NotifySeries: spider.NotifySeries{TFSecs: 60, Interval: 60, Rows: rows}})
	}
	send(a, seriesRow(a.ID, rollMS-120_000, 5000), seriesRow(a.ID, rollMS-60_000, 5001))
	send(b, seriesRow(b.ID, rollMS-60_000, 5100)) // the new contract before its roll: not the series
	send(a, seriesRow(a.ID, rollMS, 5002))        // the old contract after its roll: not the series
	send(b, seriesRow(b.ID, rollMS, 5102), seriesRow(b.ID, rollMS+60_000, 5103))
	provider.Close()
	provider.Join()
	rows := feeder.got()
	var times []int64
	var closes []float64
	for _, row := range rows {
		if row.Sid != cont.ID || row.Ins != cont || row.Adj != nil {
			t.Fatalf("row not relabelled onto the continuous instrument: sid=%d ins=%v adj=%v", row.Sid, row.Ins, row.Adj)
		}
		times = append(times, row.TimeMS)
		c, _ := row.FloatValueDefault("close")
		closes = append(closes, c)
	}
	wantTimes := []int64{rollMS - 120_000, rollMS - 60_000, rollMS, rollMS + 60_000}
	wantCloses := []float64{5000, 5001, 5102, 5103}
	if !slices.Equal(times, wantTimes) || !slices.Equal(closes, wantCloses) {
		t.Fatalf("routed rows: times=%v closes=%v want %v %v", times, closes, wantTimes, wantCloses)
	}
}

// A contract that a direct holder also needs is not unwatched with the continuous route.
func TestContinuousDropKeepsContractsInUse(t *testing.T) {
	symbols, cont, a, b := contFixture()
	line := orm.NewFactorLine(cont.ID, []orm.AdjPoint{
		{StartMS: 0, Factor: 1, Share: 1, SubID: a.ID, Ins: a},
		{StartMS: time.Now().Add(time.Hour).UnixMilli(), Factor: 0.98, Share: 1, SubID: b.ID, Ins: b},
	})
	direct := &stubDataFeeder{sid: a.ID, symbol: a.Symbol, states: []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60}}}
	provider := &LiveProvider{Symbols: symbols, Deps: liveProviderTestDeps(), FeederSet: data.FeederSet{Holders: map[int32]data.IDataFeeder{a.ID: direct}}}
	jobs := provider.continuousJobs(cont, line, "1m", 0)
	if len(jobs) != 2 || jobs[0].Ins.ID != a.ID || jobs[1].Ins.ID != b.ID {
		t.Fatalf("watch jobs: %+v", jobs)
	}
	if drop := provider.dropContinuous(cont.ID); !slices.Equal(drop, []int32{b.ID}) {
		t.Fatalf("contracts to stop watching: %v", drop)
	}
	provider.Close()
	provider.Join()
}

// The newest closed trading day of a night-session calendar is the one whose last session has ended.
func TestLastClosedRollDay(t *testing.T) {
	cal := mustNightCalendar(t)
	loc, _ := time.LoadLocation("Asia/Shanghai")
	at := func(s string) int64 {
		ts, err := time.ParseInLocation("2006-01-02 15:04", s, loc)
		if err != nil {
			t.Fatal(err)
		}
		return ts.UnixMilli()
	}
	delay := int64(10 * 60_000)
	// 03-06 (Wed) ends 15:00; the night session of the evening of 03-06 belongs to 03-07
	if day, ok := download.LastClosedRollDay(cal, at("2024-03-06 15:05"), delay); !ok || day.Date != 20240305 {
		t.Fatalf("a day is not final before the delay passed: %+v %v", day, ok)
	}
	day, ok := download.LastClosedRollDay(cal, at("2024-03-06 15:11"), delay)
	if !ok || day.Date != 20240306 || day.CloseMS != at("2024-03-06 15:00") {
		t.Fatalf("closed day at 15:11: %+v %v", day, ok)
	}
	// during the night session of the next trading day the newest closed day is still 03-06
	if day, ok = download.LastClosedRollDay(cal, at("2024-03-06 22:00"), delay); !ok || day.Date != 20240306 {
		t.Fatalf("closed day at night: %+v %v", day, ok)
	}
	// a break inside the day does not close it
	if day, ok = download.LastClosedRollDay(cal, at("2024-03-07 10:25"), delay); !ok || day.Date != 20240306 {
		t.Fatalf("closed day in the morning break: %+v %v", day, ok)
	}
	if day, ok = download.LastClosedRollDay(cal, at("2024-03-07 15:20"), delay); !ok || day.Date != 20240307 {
		t.Fatalf("closed day on 03-07: %+v %v", day, ok)
	}
}

func mustNightCalendar(t *testing.T) *calendar.Calendar {
	t.Helper()
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: "Asia/Shanghai", From: 20240101, To: 20241231, Sessions: []calendar.Template{
		{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
		{Kind: calendar.KindRegular, Start: 9 * 60, End: 10*60 + 15},
		{Kind: calendar.KindRegular, Start: 10*60 + 30, End: 11*60 + 30},
		{Kind: calendar.KindRegular, Start: 13*60 + 30, End: 15 * 60},
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return cal
}
