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

// BenchmarkDBFeederRunBatch drives DBSeriesFeeder.RunBatch (the back-test per-bar entry) over a month of
// 1m bars with a 5m consumer: stamping of the source bar, aggregation and exit cloning.
func BenchmarkDBFeederRunBatch(b *testing.B) {
	raw := adjRawBars(7, 1, 1, 1)
	symbols := catalog.NewCatalogForVenue("test")
	symbols.Cache(adjInsA)
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: btime.NewClockState(true, nil), Symbols: symbols},
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		feeder := &DBSeriesFeeder{
			SeriesFeeder: SeriesFeeder{Feeder: Feeder{
				Instrument: adjInsA,
				Deps:       deps,
				Symbols:    symbols,
				States:     []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60}, {TimeFrame: "5m", TFSecs: 300}},
				TfBars:     make(map[string][]*orm.DataSeries),
				Adjust:     FeederAdjust{Mode: core.AdjFront, AppliedMS: math.MinInt64},
				CallBack:   func(*orm.DataSeries) {},
			}},
			TfSeriesLoader: &TfSeriesLoader{TFMSecs: adjMinMS, Deps: deps, Symbols: symbols},
			Symbols:        symbols,
		}
		for j := range raw {
			cp := *raw[j]
			if err := feeder.RunBatch(SeriesBatch{DataSeries: &cp}); err != nil {
				b.Fatal(err)
			}
		}
	}
}
