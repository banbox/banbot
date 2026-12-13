package data

import (
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg/errs"
)

// The structural guarantee of the shared bar pipeline: the same stream of source bars gives the same closed bars
// whether it is replayed bar by bar from stored pages (the back-test path: RunBatch -> onNewData with batch
// synthesis) or arrives as spider messages of arbitrary size (the live path: watcher message -> live ingress ->
// onNewData). Holes, partial first and last buckets, a session calendar and an around-the-clock one are covered.

type eqBar struct {
	TimeFrame string
	TimeMS    int64
	EndMS     int64
	Values    map[string]any
}

type eqScenario struct {
	name string
	// cal is the calendar of the instrument; calID registers it ("" = around the clock)
	cal   *calendar.Calendar
	calID string
	// btTfs are the timeframes of the back-test feeder; the live feeder subscribes liveTfs and the ingress
	// assembles the spider's 1m bars into liveTfs[0].
	btTfs, liveTfs []string
	holes          float64
	extra          bool
	// zeroVolume makes some bars trade nothing. A bucket that holds few bars and no volume is not kept, which
	// depends on how many bars the aggregation sees at once, so such a stream is only the same in both paths
	// when every message carries one bar.
	zeroVolume bool
	// approx compares floats to 1e-12: the live feeder builds 1h from the ingress' 5m bars, the back-test from
	// 1m bars, and a float sum depends on the order of its additions.
	approx bool
	// first is the first bar label the stream may start at, bars the length of the stream in 1m bars
	first int64
	bars  int
}

func eqSessionCalendar(t *testing.T) *calendar.Calendar {
	t.Helper()
	cal := sessionTestAShare(t)
	return cal
}

// eqSource generates the 1m source bars of a scenario: every bar the calendar expects, minus random holes.
func eqSource(sc eqScenario, ins *orm.Instrument, seed int64) (rows []*orm.DataSeries, stored map[int64]*orm.DataSeries) {
	rng := rand.New(rand.NewSource(seed))
	const minute = int64(60000)
	cal := sc.cal
	label := cal.FirstBar(minute, sc.first+int64(rng.Intn(180))*minute)
	price := 100.0
	stored = make(map[int64]*orm.DataSeries)
	for i := 0; i < sc.bars; i++ {
		open := price
		price += rng.Float64()*2 - 1
		vol := rng.Float64() * 5
		if sc.zeroVolume && rng.Intn(13) == 0 {
			vol = 0
		}
		values := map[string]any{
			"open": open, "high": max(open, price) + 0.5, "low": min(open, price) - 0.5, "close": price,
			"volume": vol, "quote": vol * price, "buy_volume": vol / 2, "trade_num": int64(rng.Intn(20)),
		}
		if sc.extra {
			values["oi"] = rng.Float64() * 1000
		}
		row := &orm.DataSeries{
			Source: orm.SeriesSourceKline, Sid: ins.ID, TimeMS: label, EndMS: cal.BarEnd(minute, label),
			TimeFrame: "1m", Closed: true, Values: values, Ins: ins,
		}
		stored[label] = row
		// a hole exists only in the stream: storage has the bar
		if rng.Float64() >= sc.holes || i == 0 {
			rows = append(rows, row)
		}
		label = cal.NextBar(minute, label)
	}
	return rows, stored
}

func eqClone(rows []*orm.DataSeries) []*orm.DataSeries {
	out := make([]*orm.DataSeries, len(rows))
	for i, row := range rows {
		cp := *row
		cp.Values = make(map[string]any, len(row.Values))
		for k, v := range row.Values {
			cp.Values[k] = v
		}
		out[i] = &cp
	}
	return out
}

// eqReader serves the stored 1m bars of a window to the gap recovery of a feeder, as storage would.
func eqReader(stored map[int64]*orm.DataSeries, cal *calendar.Calendar) func(tf string, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error) {
	const minute = int64(60000)
	return func(tf string, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error) {
		if tf != "1m" {
			return nil, errs.NewMsg(core.ErrBadConfig, "equivalence reader serves 1m only, got %s", tf)
		}
		var out []*orm.DataSeries
		for label := cal.FirstBar(minute, startMS); label < endMS; label = cal.NextBar(minute, label) {
			if row := stored[label]; row != nil {
				out = append(out, eqClone([]*orm.DataSeries{row})[0])
			}
		}
		return out, nil
	}
}

func eqRecorder(got map[string][]eqBar) func(*orm.DataSeries) {
	return func(evt *orm.DataSeries) {
		values := make(map[string]any, len(evt.Values))
		for k, v := range evt.Values {
			values[k] = v
		}
		got[evt.TimeFrame] = append(got[evt.TimeFrame], eqBar{evt.TimeFrame, evt.TimeMS, evt.EndMS, values})
	}
}

func eqFixture(sc eqScenario, backtest bool) (*RuntimeDeps, *catalog.Catalog, *orm.Instrument) {
	symbols := catalog.NewCatalogForVenue("test")
	ins := &orm.Instrument{ID: 7, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	if sc.calID != "" {
		ins.CalendarID = sc.calID
		symbols.Calendars().Set(sc.calID, sc.cal)
		symbols.Calendars().Bind(ins)
	}
	symbols.Cache(ins)
	state := core.NewStateWith(core.WithMode(core.ModeBy(backtest, !backtest)))
	clock := btime.NewClockState(true, nil)
	return &RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: clock, Symbols: symbols},
	}, symbols, ins
}

func eqFeeder(deps *RuntimeDeps, ins *orm.Instrument, tfs []string, cb func(*orm.DataSeries), reader func(string, int64, int64) ([]*orm.DataSeries, *errs.Error)) *SeriesFeeder {
	states := make([]*pipeline.BarAssembler, len(tfs))
	for i, tf := range tfs {
		states[i] = pipeline.New(tf)
	}
	return &SeriesFeeder{Feeder: Feeder{
		Instrument: ins,
		symbols:    deps.Symbols,
		deps:       deps,
		States:     states,
		tfBars:     make(map[string][]*orm.DataSeries),
		CallBack:   cb,
		readGap:    reader,
	}}
}

// eqBacktest replays the stream the way the back-test loader does: one stored bar at a time.
func eqBacktest(t *testing.T, sc eqScenario, rows []*orm.DataSeries, stored map[int64]*orm.DataSeries) map[string][]eqBar {
	t.Helper()
	deps, _, ins := eqFixture(sc, true)
	got := make(map[string][]eqBar)
	feeder := eqFeeder(deps, ins, sc.btTfs, eqRecorder(got), eqReader(stored, sc.cal))
	if !feeder.feedMode().policy.BatchSynthesis {
		t.Fatal("back-test feeder does not batch-synthesise")
	}
	for _, row := range eqClone(rows) {
		if _, err := feeder.onNewData(60000, []*orm.DataSeries{row}); err != nil {
			t.Fatalf("back-test feed %d: %v", row.TimeMS, err)
		}
	}
	return got
}

// eqRuns splits the delivered bars into runs of bars the calendar expects one after the other: a spider message
// carries consecutive bars, holes fall between messages.
func eqRuns(rows []*orm.DataSeries, cal *calendar.Calendar) [][]*orm.DataSeries {
	const minute = int64(60000)
	var runs [][]*orm.DataSeries
	for i, row := range rows {
		if i == 0 || cal.NextBar(minute, rows[i-1].TimeMS) != row.TimeMS {
			runs = append(runs, nil)
		}
		runs[len(runs)-1] = append(runs[len(runs)-1], row)
	}
	return runs
}

// eqLive delivers the stream as spider messages of random size through the live provider: routing to the
// instrument, the ingress assembly, the ordered hand-over to the feeder.
func eqLive(t *testing.T, sc eqScenario, rows []*orm.DataSeries, stored map[int64]*orm.DataSeries, seed int64) map[string][]eqBar {
	t.Helper()
	deps, symbols, ins := eqFixture(sc, false)
	got := make(map[string][]eqBar)
	feeder := eqFeeder(deps, ins, sc.liveTfs, eqRecorder(got), eqReader(stored, sc.cal))
	if feeder.feedMode().policy.BatchSynthesis {
		t.Fatal("live feeder batch-synthesises")
	}
	provider := &LiveProvider{
		symbols:   symbols,
		deps:      deps,
		FeederSet: FeederSet{holders: map[int32]IDataFeeder{ins.ID: feeder}},
		SeriesWatcher: &SeriesWatcher{deps: deps, symbols: symbols, jobs: map[string]map[int32]*WatchJob{
			"ohlcv": {ins.ID: {Ins: ins, Symbol: ins.Symbol, TimeFrame: sc.liveTfs[0]}},
		}},
	}
	rng := rand.New(rand.NewSource(seed * 31))
	onMsg := makeOnSeriesMsg(provider)
	for _, run := range eqRuns(eqClone(rows), sc.cal) {
		for len(run) > 0 {
			n := min(1+rng.Intn(40), len(run))
			if sc.zeroVolume {
				n = 1
			}
			deps.setTimeMS(run[n-1].EndMS)
			onMsg(&SeriesMsg{
				NotifySeries: NotifySeries{TFSecs: 60, Interval: 60, Rows: run[:n]},
				Sid:          ins.ID, Stream: "ohlcv",
			})
			run = run[n:]
		}
	}
	if err := provider.Stop(); err != nil {
		t.Fatal(err)
	}
	provider.Join()
	return got
}

func TestBacktestAndLiveEmitTheSameClosedBars(t *testing.T) {
	session := eqSessionCalendar(t)
	loc, _ := time.LoadLocation("Asia/Shanghai")
	sessionFirst := time.Date(2024, 3, 4, 9, 0, 0, 0, loc).UnixMilli()
	cryptoFirst := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	scenarios := []eqScenario{
		{name: "24x7/clean", cal: calendar.FullDay, btTfs: []string{"1m", "5m", "1h"}, liveTfs: []string{"1m", "5m", "1h"}, first: cryptoFirst, bars: 1500},
		{name: "24x7/holes", cal: calendar.FullDay, btTfs: []string{"1m", "15m", "1h"}, liveTfs: []string{"1m", "15m", "1h"}, holes: 0.03, first: cryptoFirst, bars: 1500},
		{name: "24x7/extra-fields", cal: calendar.FullDay, btTfs: []string{"1m", "5m", "1h"}, liveTfs: []string{"1m", "5m", "1h"}, extra: true, holes: 0.02, first: cryptoFirst, bars: 900},
		{name: "24x7/ingress-assembles", cal: calendar.FullDay, btTfs: []string{"1m", "5m", "1h"}, liveTfs: []string{"5m", "1h"}, approx: true, first: cryptoFirst, bars: 1500},
		{name: "24x7/zero-volume", cal: calendar.FullDay, btTfs: []string{"1m", "5m", "1h"}, liveTfs: []string{"1m", "5m", "1h"}, zeroVolume: true, holes: 0.02, first: cryptoFirst, bars: 1500},
		{name: "session/clean", cal: session, calID: "XSHG-EQ", btTfs: []string{"1m", "30m", "1h"}, liveTfs: []string{"1m", "30m", "1h"}, first: sessionFirst, bars: 1300},
		{name: "session/holes", cal: session, calID: "XSHG-EQ", btTfs: []string{"1m", "30m", "1h"}, liveTfs: []string{"1m", "30m", "1h"}, holes: 0.03, first: sessionFirst, bars: 1300},
		{name: "session/daily", cal: session, calID: "XSHG-EQ", btTfs: []string{"1m", "1h", "1d"}, liveTfs: []string{"1m", "1h", "1d"}, first: sessionFirst, bars: 1300},
	}
	for _, sc := range scenarios {
		for seed := int64(1); seed <= 6; seed++ {
			t.Run(fmt.Sprintf("%s/seed%d", sc.name, seed), func(t *testing.T) {
				_, _, ins := eqFixture(sc, true)
				rows, stored := eqSource(sc, ins, seed)
				if len(rows) < 100 {
					t.Fatalf("stream too short: %d bars", len(rows))
				}
				want := eqBacktest(t, sc, rows, stored)
				got := eqLive(t, sc, rows, stored, seed)
				compared := 0
				for _, tf := range sc.liveTfs {
					if len(want[tf]) == 0 {
						t.Fatalf("%s: back-test closed no %s bar", sc.name, tf)
					}
					if !eqSame(got[tf], want[tf], sc.approx) {
						for i := 0; i < min(len(got[tf]), len(want[tf])); i++ {
							if !eqSame(got[tf][i:i+1], want[tf][i:i+1], sc.approx) {
								t.Fatalf("%s bar %d differs:\n live %+v\n  bt  %+v", tf, i, got[tf][i], want[tf][i])
							}
						}
						t.Fatalf("%s: live closed %d bars, back-test %d", tf, len(got[tf]), len(want[tf]))
					}
					for i := 1; i < len(got[tf]); i++ {
						if got[tf][i].TimeMS <= got[tf][i-1].TimeMS {
							t.Fatalf("%s bars out of order at %d", tf, i)
						}
					}
					compared += len(got[tf])
				}
				if compared == 0 {
					t.Fatal("nothing compared")
				}
			})
		}
	}
}

func eqSame(a, b []eqBar, approx bool) bool {
	if !approx {
		return reflect.DeepEqual(a, b)
	}
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		x, y := a[i], b[i]
		if x.TimeFrame != y.TimeFrame || x.TimeMS != y.TimeMS || x.EndMS != y.EndMS || len(x.Values) != len(y.Values) {
			return false
		}
		for k, v := range x.Values {
			w, ok := y.Values[k]
			if !ok {
				return false
			}
			vf, isF := v.(float64)
			wf, isG := w.(float64)
			if isF != isG || !isF && !reflect.DeepEqual(v, w) || isF && math.Abs(vf-wf) > 1e-12*max(1, math.Abs(vf)) {
				return false
			}
		}
	}
	return true
}
