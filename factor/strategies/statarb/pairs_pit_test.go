package fstatarb

import (
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/factor/stat"
)

// 067: a pair with a leg that loses its data is closed and paused (weights empty), and reopens when the leg is
// back and the band says so.
func TestPairsBuilderClosesAndPausesPairOnMissingLeg(t *testing.T) {
	// Window=5 synthetic spike at x=1.0 (< window mean 1.01) flips 5-bar OLS beta negative; opt out of beta sign guard to test missing-leg reopen.
	builder, err := newPairsBuilder(PairsSpec{Pairs: []Pair{{Y: "Y", X: "X"}}, Window: 5, Gross: 1, AllowNegativeBeta: true, Band: stat.BandConfig{Entry: 1, Exit: .2}}, map[int32]string{1: "Y", 2: "X"})
	if err != nil {
		t.Fatal(err)
	}
	seq := uint64(0)
	step := func(y, x float64, missingX bool) (map[int32]float64, []fportfolio.Diagnostic) {
		seq++
		vals := map[int32]fcore.Numeric{1: {Value: y, Validity: fcore.Valid}}
		if !missingX {
			vals[2] = fcore.Numeric{Value: x, Validity: fcore.Valid}
		}
		frame := fcore.Frame{Values: map[string]map[int32]fcore.Numeric{pairsLogOutput: vals}}
		spec := fportfolio.PortfolioSpec{StrategyID: "s", AccountID: "a", SnapshotID: "x", PlanHash: "p", FactorPlanHash: "f", UniverseVersion: "u",
			Budget: fportfolio.FrozenBudget{Version: "b", Currency: "USD", NAV: 1000}, PlanSequence: seq, DecisionTime: 10, ExecutableAt: 11, ExpireAt: 20, Mode: fportfolio.Full}
		p, diags, err := builder(frame, fcore.Universe{Version: "u", Tradable: []int32{1, 2}}, spec, research.PortfolioDefinition{})
		if err != nil {
			t.Fatal(err)
		}
		if p == nil {
			return nil, diags
		}
		return p.Targets(), p.Spec().Diagnostics
	}
	xs := []float64{1.00, 1.03, 0.98, 1.05, 1.01}
	for _, x := range xs {
		step(x+0.001*x, x, false)
	}
	w, _ := step(1.01+0.4, 1.01, false) // y spikes above the hedge line: short the spread
	if len(w) != 2 || w[1] >= 0 {
		t.Fatalf("pair did not open: %v", w)
	}
	w, diags := step(1.4, 1.01, true) // leg X vanishes: close + pause
	if len(w) != 0 {
		t.Fatalf("pair must be flat while a leg is missing: %v (%v)", w, diags)
	}
	reopened := false
	for i, x := range []float64{1.02, 0.99, 1.04, 1.0} { // data back; a fresh excursion reopens
		w, _ = step(x+0.001*x, x, false)
		if i == 3 {
			w, _ = step(x+0.4, x, false)
			reopened = len(w) == 2
		}
	}
	if !reopened {
		t.Fatalf("pair did not reopen after data came back: %v", w)
	}
}
