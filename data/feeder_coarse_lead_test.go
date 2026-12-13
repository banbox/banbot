package data

import (
	"math"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/data/replay"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
)

type coarseLeadEvent struct {
	TimeFrame string
	TimeMS    int64
	ClockMS   int64
	Open      float64
	Close     float64
}

const (
	coarseLeadHour = int64(3600_000)
	coarseLeadFine = int64(300_000)
)

// coarseLeadFeeder is a back-test feeder with states [5m, 1h (coarse source only), 4h] whose loaders are
// preloaded: fine bars exist for the hours fineHours reports, hourly bars for hours [0, hours).
func coarseLeadFeeder(t *testing.T, hours int, fineHours func(h int) bool) (*replay.DBSeriesFeeder, *RuntimeDeps, *[]coarseLeadEvent) {
	t.Helper()
	exs := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	symbols := orm.NewCatalogForVenue("runtime")
	symbols.Cache(exs)
	clock := btime.NewClockState(true, nil)
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: clock, Symbols: symbols},
	}
	start := int64(1_700_000_000_000) / (4 * coarseLeadHour) * (4 * coarseLeadHour)
	bar := func(tf string, ms, tfMS int64) *orm.DataSeries {
		px := 100 + float64(ms-start)/float64(coarseLeadHour)
		return &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: exs.ID, TimeMS: ms, EndMS: ms + tfMS, TimeFrame: tf,
			Closed: true, Ins: exs, Values: map[string]any{"open": px, "high": px + 1, "low": px - 1, "close": px,
				"volume": 1.0, "quote": px, "buy_volume": 0.5, "trade_num": int64(1)}}
	}
	var fine, coarse []*orm.DataSeries
	for h := 0; h < hours; h++ {
		ms := start + int64(h)*coarseLeadHour
		coarse = append(coarse, bar("1h", ms, coarseLeadHour))
		if fineHours(h) {
			for i := int64(0); i < coarseLeadHour/coarseLeadFine; i++ {
				fine = append(fine, bar("5m", ms+i*coarseLeadFine, coarseLeadFine))
			}
		}
	}
	loader := func(tf string, tfMS int64, rows []*orm.DataSeries) *TfSeriesLoader {
		l := &TfSeriesLoader{Instrument: exs, Symbols: symbols, Deps: deps, Timeframe: tf, TFMSecs: tfMS, rowIdx: -1,
			NextMS: math.MaxInt64}
		if len(rows) > 0 {
			// the loader ends with its preloaded rows, so it never reads the database
			l.caches, l.rowIdx, l.NextMS = rows, 0, rows[0].EndMS
			l.EndMS, l.offsetMS = rows[len(rows)-1].EndMS, rows[len(rows)-1].EndMS
		}
		return l
	}
	var got []coarseLeadEvent
	feeder := &replay.DBSeriesFeeder{
		SeriesFeeder: SeriesFeeder{Feeder: Feeder{
			Instrument: exs,
			Symbols:    symbols,
			Deps:       deps,
			States: []*pipeline.BarAssembler{
				{TimeFrame: "5m", TFSecs: 300},
				{TimeFrame: "1h", TFSecs: 3600, PhysicalOnly: true},
				{TimeFrame: "4h", TFSecs: 14400},
			},
			Hour:   loader("1h", coarseLeadHour, coarse),
			tfBars: make(map[string][]*orm.DataSeries),
			CallBack: func(evt *orm.DataSeries) {
				got = append(got, coarseLeadEvent{evt.TimeFrame, evt.TimeMS, clock.TimeMS(), evt.Values["open"].(float64),
					evt.Values["close"].(float64)})
			},
		}},
		TfSeriesLoader: loader("5m", coarseLeadFine, fine),
		symbols:        symbols,
	}
	return feeder, deps, &got
}

func replayCoarseLead(t *testing.T, feeder *replay.DBSeriesFeeder, deps *RuntimeDeps) (coarseTurns int) {
	t.Helper()
	wrapped := &countCoarseFeeder{DBSeriesFeeder: feeder}
	err := replay.RunHistFeedersCore(deps, func() []replay.IHistFeeder { return []replay.IHistFeeder{wrapped} }, make(chan int), nil, nil)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	return wrapped.coarse
}

type countCoarseFeeder struct {
	*replay.DBSeriesFeeder
	coarse int
}

func (f *countCoarseFeeder) GetBatch() replay.Batch {
	batch := f.DBSeriesFeeder.GetBatch()
	if _, ok := batch.(replay.CoarseBatch); ok {
		f.coarse++
	}
	return batch
}

func eventsOf(events []coarseLeadEvent, tf string) []coarseLeadEvent {
	var res []coarseLeadEvent
	for _, e := range events {
		if e.TimeFrame == tf {
			res = append(res, e)
		}
	}
	return res
}

// A hole in the stored bars of the finest timeframe must not hold back the timeframes built from the coarse
// loader: every 4h bar closes when the clock reaches its end, in time order with the fine bars, instead of all
// of them arriving in one burst when the fine bars resume.
func TestCoarseBarsCloseOnTimeAcrossFineHole(t *testing.T) {
	const hours = 24
	// fine bars for hours 0-1 and 18-23: the hole covers the 4h bars 4-8, 8-12, 12-16 and parts of two more
	feeder, deps, got := coarseLeadFeeder(t, hours, func(h int) bool { return h < 2 || h >= 18 })
	if turns := replayCoarseLead(t, feeder, deps); turns != 16 {
		t.Fatalf("coarse bars leading the replay: %d, want the 16 hours without fine bars", turns)
	}
	big := eventsOf(*got, "4h")
	if len(big) != hours/4 {
		t.Fatalf("4h bars: %d, want %d: %+v", len(big), hours/4, big)
	}
	for i, e := range big {
		if i > 0 && e.TimeMS-big[i-1].TimeMS != 4*coarseLeadHour {
			t.Fatalf("4h bar %d starts at %d after %d: not consecutive", i, e.TimeMS, big[i-1].TimeMS)
		}
		if e.ClockMS != e.TimeMS+4*coarseLeadHour {
			t.Fatalf("4h bar %d of %d closed with the clock at %d, want its end %d", i, e.TimeMS, e.ClockMS, e.TimeMS+4*coarseLeadHour)
		}
	}
	// the whole replay is in time order: no bar is delivered after a later one
	last := int64(0)
	for i, e := range *got {
		if e.ClockMS < last {
			t.Fatalf("event %d (%s at %d) delivered with the clock at %d after %d", i, e.TimeFrame, e.TimeMS, e.ClockMS, last)
		}
		last = e.ClockMS
	}
	if fine := eventsOf(*got, "5m"); len(fine) != 8*12 {
		t.Fatalf("5m bars: %d, want only the %d stored ones", len(fine), 8*12)
	}
}

// Coarse bars that exist past the last stored fine bar are still delivered, and those before the first one too.
func TestCoarseBarsCloseWithoutFineBarsAtTheEdges(t *testing.T) {
	feeder, deps, got := coarseLeadFeeder(t, 16, func(h int) bool { return h >= 4 && h < 8 })
	if turns := replayCoarseLead(t, feeder, deps); turns != 12 {
		t.Fatalf("coarse bars leading the replay: %d, want 12", turns)
	}
	big := eventsOf(*got, "4h")
	if len(big) != 4 {
		t.Fatalf("4h bars: %d, want 4: %+v", len(big), big)
	}
	for i, e := range big {
		if e.ClockMS != e.TimeMS+4*coarseLeadHour {
			t.Fatalf("4h bar %d closed with the clock at %d, want %d", i, e.ClockMS, e.TimeMS+4*coarseLeadHour)
		}
	}
}

// With complete fine bars the coarse loader never leads: the replay is driven by the finest timeframe alone.
func TestCoarseLoaderDoesNotLeadCompleteFineBars(t *testing.T) {
	feeder, deps, got := coarseLeadFeeder(t, 12, func(int) bool { return true })
	if turns := replayCoarseLead(t, feeder, deps); turns != 0 {
		t.Fatalf("coarse bars led a replay with complete fine bars %d times", turns)
	}
	if big, fine := eventsOf(*got, "4h"), eventsOf(*got, "5m"); len(big) != 3 || len(fine) != 12*12 {
		t.Fatalf("4h bars %d, 5m bars %d, want 3 and %d", len(big), len(fine), 12*12)
	}
}

// A live feeder keeps its schedule: the coarse loader is only read along with the finest bars.
func TestCoarseLoaderLeadsOnlyInBacktest(t *testing.T) {
	feeder, deps, _ := coarseLeadFeeder(t, 8, func(h int) bool { return h >= 6 })
	deps.Core.SetMode(core.ModeLive)
	if feeder.coarseLeads() {
		t.Fatal("coarse loader leads outside a back-test")
	}
	if next := feeder.getNextMS(); next != feeder.TfSeriesLoader.nextMS {
		t.Fatalf("next time %d, want the finest loader's %d", next, feeder.TfSeriesLoader.nextMS)
	}
}

// A factor point that takes effect inside the hole re-anchors the feeder at the coarse bar of that time, once:
// the timeframes built from the coarse loader carry the same adjusted bars as a replay with complete fine bars.
func TestCoarseBarsAcrossFineHoleAreAdjustedAtTheirOwnTime(t *testing.T) {
	const hours = 24
	run := func(fineHours func(h int) bool) ([]coarseLeadEvent, []*orm.AdjEvent) {
		feeder, deps, got := coarseLeadFeeder(t, hours, fineHours)
		pointMS := feeder.hour.caches[10].TimeMS // inside the 4h bar 8-12
		var events []*orm.AdjEvent
		feeder.adjust = FeederAdjust{line: orm.NewFactorLine(feeder.ID, []orm.AdjPoint{{StartMS: pointMS, Factor: 2, Share: 2}}),
			mode: core.AdjFront, appliedMS: math.MinInt64}
		feeder.OnAdjEvent = func(evt *orm.AdjEvent) { events = append(events, evt) }
		replayCoarseLead(t, feeder, deps)
		return eventsOf(*got, "4h"), events
	}
	want, wantEvents := run(func(int) bool { return true })
	got, gotEvents := run(func(h int) bool { return h < 2 || h >= 18 })
	if len(wantEvents) != 1 || len(gotEvents) != 1 || gotEvents[0].TimeMS != wantEvents[0].TimeMS {
		t.Fatalf("adjust events: %d with the hole, %d without, want one at the same time", len(gotEvents), len(wantEvents))
	}
	if len(want) != hours/4 || len(got) != len(want) {
		t.Fatalf("4h bars: %d with the hole, %d without, want %d", len(got), len(want), hours/4)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("4h bar %d differs:\n got %+v\nwant %+v", i, got[i], want[i])
		}
	}
	// the bar the point falls into opened in the old price space (raw open 108) and was moved to the new one
	if straddle := want[2]; straddle.Open == 108 || straddle.Close != 111 {
		t.Fatalf("fixture does not re-anchor the open 4h bar: %+v", straddle)
	}
}
