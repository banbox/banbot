package data

import (
	"math"
	"testing"

	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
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
func coarseLeadFeeder(t *testing.T, hours int, fineHours func(h int) bool) (*DBSeriesFeeder, *RuntimeDeps, *[]coarseLeadEvent) {
	t.Helper()
	exs := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	symbols := catalog.NewCatalogForVenue("runtime")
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
		l := &TfSeriesLoader{Instrument: exs, Symbols: symbols, Deps: deps, Timeframe: tf, TFMSecs: tfMS, RowIdx: -1,
			NextMS: math.MaxInt64}
		if len(rows) > 0 {
			// the loader ends with its preloaded rows, so it never reads the database
			l.Caches, l.RowIdx, l.NextMS = rows, 0, rows[0].EndMS
			l.EndMS, l.OffsetMS = rows[len(rows)-1].EndMS, rows[len(rows)-1].EndMS
		}
		return l
	}
	var got []coarseLeadEvent
	feeder := &DBSeriesFeeder{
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
			TfBars: make(map[string][]*orm.DataSeries),
			CallBack: func(evt *orm.DataSeries) {
				got = append(got, coarseLeadEvent{evt.TimeFrame, evt.TimeMS, clock.TimeMS(), evt.Values["open"].(float64),
					evt.Values["close"].(float64)})
			},
		}},
		TfSeriesLoader: loader("5m", coarseLeadFine, fine),
		Symbols:        symbols,
	}
	return feeder, deps, &got
}

// A live feeder keeps its schedule: the coarse loader is only read along with the finest bars.
func TestCoarseLoaderLeadsOnlyInBacktest(t *testing.T) {
	feeder, deps, _ := coarseLeadFeeder(t, 8, func(h int) bool { return h >= 6 })
	deps.Core.SetMode(core.ModeLive)
	if feeder.CoarseLeads() {
		t.Fatal("coarse loader leads outside a back-test")
	}
	if next := feeder.GetNextMS(); next != feeder.TfSeriesLoader.NextMS {
		t.Fatalf("next time %d, want the finest loader's %d", next, feeder.TfSeriesLoader.NextMS)
	}
}
