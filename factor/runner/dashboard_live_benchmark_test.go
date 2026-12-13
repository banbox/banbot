package runner

import (
	"context"
	"testing"

	"github.com/banbox/banbot/factor/backtest"
	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

type dashboardBenchSink struct{}

func (dashboardBenchSink) StrategyNAV(context.Context, int64) (float64, error) {
	return 10_000, nil
}

func (dashboardBenchSink) ProcessSnapshot(context.Context, *fportfolio.TargetPortfolio, map[int32]backtest.Quote, int64) error {
	return nil
}

func BenchmarkLiveFactorBarAndTick(b *testing.B) {
	c := ArchiveConfig(b, false)
	c.Manifest.Costs.FundingPolicy = "explicit-zero"
	c.Manifest.Portfolio.K = 1
	c.Snapshot.Universe = fcore.Universe{
		Version: "u", Investable: []int32{1, 2}, Reference: []int32{1, 2},
		Tradable: []int32{1, 2}, Tracked: []int32{1, 2}, Static: true,
	}
	plan, err := fcore.New().Add("close", fcore.Field("kline", "close", "1h")).Compile()
	if err != nil {
		b.Fatal(err)
	}
	c.Plan = plan
	c.Combo = research.ComboSpec{Method: research.Fixed, Columns: []string{"close"}, Weights: map[string]float64{"close": 1}}
	var now, grid int64
	live, err := NewLive(context.Background(), c, dashboardBenchSink{}, func() int64 { return now }, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer live.Stop()
	ctx := context.Background()
	observe := func(source, tf, field string, at, start int64) {
		for sid := int32(1); sid <= 2; sid++ {
			r := fstore.VersionRecord{
				Series: orm.DataSeries{
					Source: source, TimeFrame: tf, Sid: sid, Closed: true,
					TimeMS: start, EndMS: at, Values: map[string]any{field: float64(sid) * 100},
				},
				EventTime: at, AvailableAt: now, IngestedAt: now, Revision: 1, SourceVersion: "v1",
			}
			if err := live.Observe(ctx, r); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		grid += c.DecisionInterval
		now = grid + 2
		observe("kline", "1h", "close", grid, grid-c.DecisionInterval)
		if err := live.Flush(ctx, grid); err != nil {
			b.Fatal(err)
		}
		now += 2 * c.LatencyMS
		observe("tick", "event", "price", now, now)
	}
}
