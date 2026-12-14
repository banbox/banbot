// Package runnertest holds fixtures shared by tests of packages built on the runner (statarb).
package runnertest

import (
	"context"
	"fmt"
	"github.com/banbox/banbot/internal/fsroot"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/factor/backtest"
	fcore "github.com/banbox/banbot/factor/core"
	finput "github.com/banbox/banbot/factor/input"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/factor/runner"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

type Capture struct {
	Targets  map[int64]map[int32]float64
	reports  []research.Report
	executed []int64
}

func (o *Capture) Decision(f fcore.Frame, p *fportfolio.TargetPortfolio, _ []fportfolio.Diagnostic) error {
	if p != nil {
		o.Targets[f.DecisionTime] = p.Targets()
	}
	return nil
}

func (o *Capture) Evaluation(r research.Report) error { o.reports = append(o.reports, r); return nil }
func (o *Capture) Executed(_ *fportfolio.TargetPortfolio, _ backtest.State, at int64) error {
	o.executed = append(o.executed, at)
	return nil
}

func ArchiveConfig(t testing.TB, perturb bool) runner.Config {
	t.Helper()
	store, _ := fstore.NewVersionStore(3000)
	sids := make([]int32, 24)
	symbols := map[int32]string{}
	const hour int64 = 3600000
	put := func(source, freq string, sid int32, at, available int64, values map[string]any) {
		t.Helper()
		err := store.Put(fstore.VersionRecord{Series: orm.DataSeries{Source: source, TimeFrame: freq, Sid: sid, TimeMS: at, EndMS: at, Closed: true, Values: values}, EventTime: at, AvailableAt: available, IngestedAt: available, Revision: 1, SourceVersion: "v1"})
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := range sids {
		sid := int32(i + 1)
		sids[i] = sid
		symbols[sid] = fmt.Sprint("asset", sid)
		for bar := int64(1); bar <= 28; bar++ {
			at := bar * hour
			price := 100 + float64(i+1)*float64(bar) + float64((bar*bar+int64(i))%7)
			values := map[string]any{"close": price, "custom": int64(bar), "nullable": nil}
			if sid == 24 && bar == 25 {
				values["close"] = nil
			}
			put("kline", "1h", sid, at, at, values)
			p := price
			if perturb && bar >= 27 {
				p *= 1.7
			}
			if !(sid == 23 && bar == 27) {
				put("tick", "event", sid, at+1, at+1, map[string]any{"price": p})
			}
			put("funding", "event", sid, at+2, at+2, map[string]any{"rate": .0001})
		}
	}
	path := filepath.Join(t.TempDir(), "raw.gob")
	if _, err := store.Export(path); err != nil {
		t.Fatal(err)
	}
	return runner.Config{
		Mode: runner.Weights,
		AccountConfig: runner.AccountConfig{
			StrategyID: "s",
			AccountID:  "a",
			InitialNAV: 10000,
		},
		DecisionConfig: runner.DecisionConfig{
			DecisionInterval: hour,
			LatencyMS:        1,
			ExpiryMS:         60000,
			Factor:           research.DefaultMomentumVolConfig(),
		},
		InputConfig: runner.InputConfig{
			Chunks:        []finput.Chunk{{Path: path, From: hour, To: 28*hour + 2}},
			Files:         fsroot.UnconfinedGrant(),
			Snapshot:      fcore.SnapshotSpec{Universe: fcore.Universe{Version: "u", Investable: sids, Reference: sids, Tradable: sids, Evaluation: sids, Tracked: sids, Static: true}, SIDMap: symbols, Schemas: map[string]string{"kline": "s1", "tick": "s1", "funding": "s1"}, SourceVersions: map[string]string{"kline": "v1", "tick": "v1", "funding": "v1"}, VisibilityPolicy: "available-at", AdjustmentVersion: "raw"},
			Prices:        runner.PriceStream{Source: "tick", TimeFrame: "event", Field: "price"},
			FundingSource: "funding",
		},
		OutputConfig: runner.OutputConfig{
			MaxRecords: 3000,
			MaxPending: 10,
			Manifest:   research.ManifestSpec{CodeRevision: "test", Currency: "USD", Portfolio: research.PortfolioDefinition{K: 5, LongNotional: .5, ShortNotional: .5, Mode: fportfolio.Full}, Labels: []research.LabelSpec{{Name: "1h", Kind: research.ExecutableReturn, Horizon: hour, PeriodsPerYear: 8760, Overlapping: true}}, Costs: research.CostSpec{FeeRate: .001, SlippageRate: .001, FundingPolicy: "required-stream"}},
		},
	}
}

type LiveSink struct {
	targets []*fportfolio.TargetPortfolio
	at      []int64
}

func (s *LiveSink) StrategyNAV(context.Context, int64) (float64, error) { return 10000, nil }
func (s *LiveSink) ProcessSnapshot(_ context.Context, p *fportfolio.TargetPortfolio, _ map[int32]backtest.Quote, at int64) error {
	s.targets = append(s.targets, p)
	s.at = append(s.at, at)
	return nil
}

func PitConfig(t *testing.T, lastBar map[int32]int64, bars int64, minRatio float64) runner.Config {
	t.Helper()
	return pitConfigFrom(t, nil, lastBar, bars, minRatio)
}

// pitConfigFrom is pitConfig with a per-instrument first bar (late listing).
func pitConfigFrom(t *testing.T, firstBar, lastBar map[int32]int64, bars int64, minRatio float64) runner.Config {
	t.Helper()
	return pitConfigFn(t, func(sid int32, bar int64) bool { return bar >= firstBar[sid] && bar <= lastBar[sid] }, bars, minRatio)
}

// pitConfigFn is pitConfig with an arbitrary per-instrument presence function (late listing, delisting, holes).
func pitConfigFn(t *testing.T, present func(sid int32, bar int64) bool, bars int64, minRatio float64) runner.Config {
	t.Helper()
	c := ArchiveConfig(t, false)
	c.Mode = runner.Weights
	c.Manifest.Costs.FundingPolicy = "explicit-zero"
	c.Manifest.Portfolio.K = 1
	c.Manifest.Labels = nil
	c.FundingSource = ""
	c.Prices = runner.PriceStream{Source: "tick", TimeFrame: "event", Field: "price"}
	c.PITMinUniverseRatio = minRatio
	sids := []int32{1, 2, 3}
	c.Snapshot.Universe = fcore.Universe{Version: "three", Static: true, Investable: sids, Tradable: sids, Evaluation: sids, Tracked: sids}
	c.Snapshot.SIDMap = map[int32]string{1: "A", 2: "B", 3: "C"}
	c.Snapshot.Schemas = map[string]string{"kline": "s1", "tick": "s1"}
	c.Snapshot.SourceVersions = map[string]string{"kline": "v1", "tick": "v1"}
	var err error
	c.Plan, err = fcore.New().Add("close", fcore.Field("kline", "close", "1h")).Compile()
	if err != nil {
		t.Fatal(err)
	}
	c.Combo = research.ComboSpec{Method: research.Fixed, Columns: []string{"close"}, Weights: map[string]float64{"close": 1}}
	store, err := fstore.NewVersionStore(400)
	if err != nil {
		t.Fatal(err)
	}
	const hour int64 = 3600000
	price := map[int32]float64{1: 200, 2: 100, 3: 300} // 3 is the top score -> long; 2 the bottom -> short
	for _, sid := range sids {
		for bar := int64(1); bar <= bars; bar++ {
			if !present(sid, bar) {
				continue
			}
			at := bar * hour
			err = store.Put(fstore.VersionRecord{Series: orm.DataSeries{Source: "kline", TimeFrame: "1h", Sid: sid, TimeMS: at - hour, EndMS: at, Closed: true, Values: map[string]any{"close": price[sid]}}, EventTime: at, AvailableAt: at, IngestedAt: at, Revision: 1, SourceVersion: "v1"})
			if err != nil {
				t.Fatal(err)
			}
			err = store.Put(fstore.VersionRecord{Series: orm.DataSeries{Source: "tick", TimeFrame: "event", Sid: sid, TimeMS: at + 1, EndMS: at + 1, Closed: true, Values: map[string]any{"price": price[sid]}}, EventTime: at + 1, AvailableAt: at + 1, IngestedAt: at + 1, Revision: 1, SourceVersion: "v1"})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	path := filepath.Join(t.TempDir(), "pit.gob")
	if _, err = store.Export(path); err != nil {
		t.Fatal(err)
	}
	c.Chunks = []finput.Chunk{{Path: path, From: hour, To: bars*hour + 2}}
	c.Files = fsroot.UnconfinedGrant()
	return c
}
