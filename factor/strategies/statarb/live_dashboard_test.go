package fstatarb

import (
	"context"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/factor/runner/runnertest"

	fcore "github.com/banbox/banbot/factor/core"
	runner "github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/factor/stat"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

func TestLiveDashboardPairs(t *testing.T) {
	cfg := runnertest.ArchiveConfig(t, false)
	cfg.Definition = fmt.Sprintf("test-live-dashboard-pairs-%d", time.Now().UnixNano())
	cfg.StrategyID = "dashboard-pairs"
	cfg.Manifest.Costs.FundingPolicy = "explicit-zero"
	cfg.Snapshot.Universe = fcore.Universe{
		Version: "u", Investable: []int32{1, 2}, Tradable: []int32{1, 2},
		Reference: []int32{1, 2}, Tracked: []int32{1, 2}, Static: true,
	}
	err := RegisterPairs(runner.Default(), cfg.Definition, func(*runner.Params) (PairsSpec, error) {
		return PairsSpec{
			Pairs: []Pair{{Y: "asset1", X: "asset2"}}, Window: 6,
			Band: stat.BandConfig{Entry: 1.0, Exit: 0.2},
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, prepared := range []bool{false, true} {
		t.Run(fmt.Sprintf("prepared=%t", prepared), func(t *testing.T) {
			c := cfg
			if prepared {
				var err error
				c, err = runner.PreparePortfolioConfig(c)
				if err != nil {
					t.Fatal(err)
				}
			}
			var now int64
			live, err := runner.NewLive(context.Background(), c, &runnertest.LiveSink{}, func() int64 { return now }, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer live.Stop()
			initial, ok := live.DashboardPairs()
			if !ok || len(initial) != 1 || initial[0].Kind != "static" || initial[0].Position != 0 ||
				!slices.Equal(initial[0].Symbols, []string{"asset1", "asset2"}) {
				t.Fatalf("initial snapshot = %+v, %t", initial, ok)
			}
			initial[0].Symbols[0] = "changed"
			xs := []float64{1.00, 1.05, 0.96, 1.06, 1.015, 1.017}
			for i, x := range xs {
				at := int64(i+1) * c.DecisionInterval
				now = at + 2
				y := 0.25*x + 0.001*float64(i%2)
				if i == len(xs)-1 {
					y += 0.08
				}
				for j, logPrice := range []float64{y, x} {
					r := fstore.VersionRecord{
						Series: orm.DataSeries{
							Source: "kline", TimeFrame: "1h", Sid: int32(j + 1), Closed: true,
							TimeMS: at - c.DecisionInterval, EndMS: at, Values: map[string]any{"close": math.Exp(logPrice)},
						},
						EventTime: at, AvailableAt: at, IngestedAt: at, Revision: 1, SourceVersion: "v1",
					}
					if err := live.Observe(context.Background(), r); err != nil {
						t.Fatal(err)
					}
				}
				if err := live.Flush(context.Background(), at); err != nil {
					t.Fatal(err)
				}
			}
			rows, ok := live.DashboardPairs()
			if !ok || len(rows) != 1 || rows[0].Position != -1 || rows[0].Symbols[0] != "asset1" {
				t.Fatalf("snapshot after decision = %+v, %t", rows, ok)
			}
			if initial[0].Position != 0 {
				t.Fatalf("previous snapshot changed: %+v", initial)
			}
			live.Stop()
			if rows, ok := live.DashboardPairs(); ok || rows != nil {
				t.Fatalf("stopped snapshot = %+v, %t", rows, ok)
			}
		})
	}
}

func TestDashboardBasketsCopyLegs(t *testing.T) {
	tracker := &basketsTracker{states: []*basketState{
		{def: BasketDef{Name: "three-leg", Symbols: []string{"A", "B", "C"}}, pos: 1},
		{def: BasketDef{Name: "missing-leg", Symbols: []string{"D", "E", "F"}}, unavailable: "F"},
	}}
	rows := tracker.dashboardPairs()
	if rows[0].Kind != "basket" || rows[0].ID != "three-leg" || rows[0].Position != 1 ||
		!slices.Equal(rows[0].Symbols, []string{"A", "B", "C"}) ||
		rows[1].Unavailable != "leg_unavailable" || rows[1].UnavailableLeg != "F" {
		t.Fatalf("basket state = %+v", rows)
	}
	rows[0].Symbols[0] = "changed"
	if tracker.states[0].def.Symbols[0] != "A" {
		t.Fatal("snapshot aliases basket legs")
	}
}
