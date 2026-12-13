package data

import (
	"fmt"
	"math"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg/errs"
)

// benchHistFeeder emits bars at a fixed step with a per-symbol phase so that heap scheduling
// sees both distinct and tied bar times.
type benchHistFeeder struct {
	symbol string
	next   int64
	step   int64
	left   int
}

func (f *benchHistFeeder) getNextMS() int64 {
	if f.left <= 0 {
		return maxHistMS
	}
	return f.next
}
func (f *benchHistFeeder) SetSeek(int64)  {}
func (f *benchHistFeeder) SetEndMS(int64) {}
func (f *benchHistFeeder) GetBatch() Batch {
	if f.left <= 0 {
		return nil
	}
	return benchBatch(f.next)
}
func (f *benchHistFeeder) RunBatch(Batch) *errs.Error { return nil }
func (f *benchHistFeeder) CallNext()                  { f.next += f.step; f.left-- }
func (f *benchHistFeeder) Type() string               { return "stub" }
func (f *benchHistFeeder) getSymbol() string          { return f.symbol }

const maxHistMS = int64(1<<63 - 1)

type benchBatch int64

func (b benchBatch) TimeMS() int64 { return int64(b) }

func benchmarkHistHeap(b *testing.B, symbols, bars int) {
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest))},
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		feeders := make([]IHistFeeder, symbols)
		for j := range feeders {
			feeders[j] = &benchHistFeeder{symbol: fmt.Sprintf("S%03d/USDT", j), next: 60000, step: 60000, left: bars}
		}
		err := runHistFeedersWithDrainObserver(deps, func() []IHistFeeder { return feeders }, make(chan int), nil, nil)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkHistHeap200Symbols measures the heap scheduling of the back-test replay loop over 200 symbols
// that all bar at the same times (hashed tie-break path is exercised by the backtest bar order test).
func BenchmarkHistHeap200Symbols(b *testing.B) { benchmarkHistHeap(b, 200, 50) }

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
				deps:       deps,
				symbols:    symbols,
				States:     []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60}, {TimeFrame: "5m", TFSecs: 300}},
				tfBars:     make(map[string][]*orm.DataSeries),
				adjust:     feederAdjust{mode: core.AdjFront, appliedMS: math.MinInt64},
				CallBack:   func(*orm.DataSeries) {},
			}},
			TfSeriesLoader: &TfSeriesLoader{TFMSecs: adjMinMS, deps: deps, symbols: symbols},
			symbols:        symbols,
		}
		for j := range raw {
			cp := *raw[j]
			if err := feeder.RunBatch(SeriesBatch{DataSeries: &cp}); err != nil {
				b.Fatal(err)
			}
		}
	}
}
