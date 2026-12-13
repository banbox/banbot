package runner

import (
	"context"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/stat"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

func TestLiveDashboardPairs(t *testing.T) {
	cfg := archiveConfig(t, false)
	cfg.Definition = fmt.Sprintf("test-live-dashboard-pairs-%d", time.Now().UnixNano())
	cfg.StrategyID = "dashboard-pairs"
	cfg.Manifest.Costs.FundingPolicy = "explicit-zero"
	cfg.Snapshot.Universe = fcore.Universe{
		Version: "u", Investable: []int32{1, 2}, Tradable: []int32{1, 2},
		Reference: []int32{1, 2}, Tracked: []int32{1, 2}, Static: true,
	}
	err := RegisterPairs(Default(), cfg.Definition, func(*Params) (PairsSpec, error) {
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
				c, err = PreparePortfolioConfig(c)
				if err != nil {
					t.Fatal(err)
				}
			}
			var now int64
			live, err := NewLive(c, &liveSink{}, func() int64 { return now }, nil)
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

func TestLiveDashboardPairsBusyAndUnsupported(t *testing.T) {
	live := &Live{ctx: context.Background()}
	if rows, ok := live.DashboardPairs(); ok || rows != nil {
		t.Fatalf("unsupported snapshot = %+v, %t", rows, ok)
	}
	live.c.Observers = &RunObservers{DashboardPairs: func() []DashboardPair { return []DashboardPair{} }}
	if rows, ok := live.DashboardPairs(); !ok || rows == nil || len(rows) != 0 {
		t.Fatalf("available empty snapshot = %+v, %t", rows, ok)
	}
	live.workMu.Lock()
	defer live.workMu.Unlock()
	if _, ok := live.DashboardPairs(); !ok {
		t.Fatal("dashboard must not contend for the execution gate")
	}
	live.dashboardBuilderBusy = true
	if _, ok := live.DashboardPairs(); ok {
		t.Fatal("snapshot available during a builder update")
	}
	live.mu.Lock()
	defer live.mu.Unlock()
	done := make(chan bool, 1)
	go func() {
		rows, ok := live.DashboardPairs()
		done <- ok || rows != nil
	}()
	select {
	case available := <-done:
		if available {
			t.Fatal("busy snapshot was available")
		}
	case <-time.After(time.Second):
		t.Fatal("busy snapshot blocked")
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

func BenchmarkLiveDashboardPairsPolling(b *testing.B) {
	tracker := &pairsTracker{states: make([]*pairState, 16), names: make([]Pair, 16)}
	for i := range tracker.states {
		tracker.states[i] = &pairState{}
		tracker.names[i] = Pair{Y: fmt.Sprintf("Y%d", i), X: fmt.Sprintf("X%d", i)}
	}
	live := &Live{ctx: context.Background(), c: Config{Observers: &RunObservers{DashboardPairs: tracker.dashboardPairs}}}
	b.Run("16_pairs", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rows, ok := live.DashboardPairs()
			if !ok || len(rows) != len(tracker.states) {
				b.Fatal("snapshot unavailable")
			}
		}
	})
	b.Run("busy", func(b *testing.B) {
		live.mu.Lock()
		defer live.mu.Unlock()
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := live.DashboardPairs(); ok {
				b.Fatal("snapshot available during work")
			}
		}
	})
}
