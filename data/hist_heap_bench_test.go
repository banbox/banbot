package data

import (
	"fmt"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/replay"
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

func (f *benchHistFeeder) SetSeek(int64) {}

func (f *benchHistFeeder) SetEndMS(int64) {}

func (f *benchHistFeeder) GetBatch() replay.Batch {
	if f.left <= 0 {
		return nil
	}
	return benchBatch(f.next)
}

func (f *benchHistFeeder) RunBatch(replay.Batch) *errs.Error { return nil }

func (f *benchHistFeeder) CallNext() { f.next += f.step; f.left-- }

func (f *benchHistFeeder) Type() string { return "stub" }

func (f *benchHistFeeder) GetSymbol() string { return f.symbol }

const maxHistMS = int64(1<<63 - 1)

type benchBatch int64

func (b benchBatch) TimeMS() int64 { return int64(b) }

func benchmarkHistHeap(b *testing.B, symbols, bars int) {
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest))},
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		feeders := make([]replay.IHistFeeder, symbols)
		for j := range feeders {
			feeders[j] = &benchHistFeeder{symbol: fmt.Sprintf("S%03d/USDT", j), next: 60000, step: 60000, left: bars}
		}
		err := replay.RunHistFeedersCore(deps, func() []replay.IHistFeeder { return feeders }, make(chan int), nil, nil)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkHistHeap200Symbols measures the heap scheduling of the back-test replay loop over 200 symbols
// that all bar at the same times (hashed tie-break path is exercised by the backtest bar order test).
func BenchmarkHistHeap200Symbols(b *testing.B) { benchmarkHistHeap(b, 200, 50) }
