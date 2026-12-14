package risk

import (
	"math"
	"testing"

	"github.com/banbox/banbot/pkg/stats"
)

func TestCovarianceNumericalRepresentation(t *testing.T) {
	for _, rows := range [][][]float64{{{-1e200}, {1e200}}, {{-math.MaxFloat64}, {math.MaxFloat64}}, {{-1e-200}, {1e-200}}} {
		if got, err := EstimateCovariance(rows, CovOptions{}); err == nil {
			t.Fatalf("unrepresentable covariance accepted: %+v", got)
		}
	}
	for _, scale := range []float64{1e150, 1e-150} {
		got, err := EstimateCovariance([][]float64{{-scale}, {scale}}, CovOptions{})
		want := 2 * scale * scale
		if err != nil || !stats.IsFinite(got.Matrix[0][0]) || math.Abs(got.Matrix[0][0]/want-1) > 1e-14 {
			t.Fatalf("representable covariance=%+v error=%v, want %g", got, err, want)
		}
	}
	got, err := EstimateCovariance([][]float64{{math.MaxFloat64}, {math.MaxFloat64}}, CovOptions{})
	if err != nil || got.Matrix[0][0] != 0 {
		t.Fatalf("constant covariance=%+v error=%v", got, err)
	}
	// A large common offset must not destroy the representable small variance.
	x := 1e154
	y := math.Nextafter(x, math.Inf(1))
	got, err = EstimateCovariance([][]float64{{x}, {y}}, CovOptions{})
	want := (y - x) * (y - x) / 2
	if err != nil || math.Abs(got.Matrix[0][0]/want-1) > 1e-14 {
		t.Fatalf("offset covariance=%+v error=%v, want %g", got, err, want)
	}
}

func TestCovarianceHandCalculationAndShrinkage(t *testing.T) {
	for _, diagonal := range []bool{false, true} {
		for _, shrink := range []float64{0, .5, 1} {
			opts := CovOptions{Kind: CovShrunk, Shrinkage: shrink}
			if diagonal {
				opts.Kind = CovDiagonal
			}
			got, err := EstimateCovariance([][]float64{{1, 2}, {2, 4}, {3, 6}}, opts)
			if err != nil {
				t.Fatal(err)
			}
			wantOff := 2 * (1 - shrink)
			wantShrink := shrink
			if diagonal {
				wantOff, wantShrink = 0, 1
			}
			m := got.Matrix
			if got.Samples != 3 || got.Shrinkage != wantShrink || m[0][0] != 1 || m[1][1] != 4 || m[0][1] != wantOff || m[1][0] != wantOff || m[0][0]*m[1][1]-m[0][1]*m[1][0] < 0 {
				t.Fatalf("wrong covariance/shrinkage or non-PSD: %+v", got)
			}
		}
	}
}

func TestCovarianceOptimizerHardLimitsAndTurnoverInfeasible(t *testing.T) {
	estimate, err := EstimateCovariance([][]float64{{1, 2}, {2, 4}, {3, 6}}, CovOptions{Kind: CovShrunk, Shrinkage: .5})
	if err != nil || math.Abs(estimate.Matrix[0][1]-1) > 1e-12 || estimate.Matrix[1][1] != 4 {
		t.Fatalf("%+v %v", estimate, err)
	}
	r, err := Optimize(OptimizeSpec{ExpectedReturns: []float64{1, .5}, Covariance: [][]float64{{1, 0}, {0, 1}}, RiskAversion: 1, Constraints: Constraints{Gross: 1, MaxWeight: .4, LongOnly: true, Groups: []string{"a", "b"}, GroupCaps: map[string]float64{"a": .3}}})
	if err != nil || r.Status != "feasible" || r.Weights[0] > .3+1e-9 || r.Weights[1] > .4+1e-9 {
		t.Fatalf("%+v %v", r, err)
	}
	r, err = Optimize(OptimizeSpec{ExpectedReturns: []float64{1}, Previous: []float64{2}, Covariance: [][]float64{{1}}, RiskAversion: 1, Constraints: Constraints{Gross: 1, MaxWeight: 1, LimitTurnover: true, TurnoverBudget: 0}})
	if err != nil || r.Status != "infeasible" || r.Violations["gross"] != 1 || r.OneWayTurnover != 0 {
		t.Fatalf("must preserve hard turnover: %+v %v", r, err)
	}
	if _, err := Optimize(OptimizeSpec{ExpectedReturns: []float64{1, 1}, Covariance: [][]float64{{1, 2}, {2, 1}}, RiskAversion: 1, Constraints: Constraints{Gross: 1}}); err == nil {
		t.Fatal("indefinite risk matrix accepted")
	}
}
