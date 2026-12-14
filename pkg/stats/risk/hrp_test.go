package risk

import (
	"math"
	"reflect"
	"testing"

	"github.com/banbox/banbot/pkg/stats"
)

func TestHRPFiniteCovarianceScaleInvariance(t *testing.T) {
	for _, covariance := range [][][]float64{
		{{1, 0}, {0, 1}},
		{{1, 1}, {1, 1}},
		{{.5, .1, 0}, {.1, .8, .1}, {0, .1, 1}},
	} {
		baseline, err := HierarchicalRiskParity(covariance)
		if err != nil {
			t.Fatal(err)
		}
		for _, scale := range []float64{1e-308, 1e308} {
			scaled := make([][]float64, len(covariance))
			for i, row := range covariance {
				scaled[i] = make([]float64, len(row))
				for j, v := range row {
					scaled[i][j] = v * scale
				}
			}
			result, err := HierarchicalRiskParity(scaled)
			if err != nil {
				t.Fatal(scale, err)
			}
			if !reflect.DeepEqual(result.Order, baseline.Order) {
				t.Fatal("scale changed order", scale, result, baseline)
			}
			for i, w := range result.Weights {
				if !stats.IsFinite(w) || math.Abs(w-baseline.Weights[i]) > 1e-12 {
					t.Fatal("scale changed allocation", scale, result, baseline)
				}
			}
		}
	}
}

func TestHRPDiagonalSingularAndInvalid(t *testing.T) {
	r, err := HierarchicalRiskParity([][]float64{{1, 0}, {0, 4}})
	if err != nil {
		t.Fatal(err)
	}
	near(t, r.Weights[0], .8)
	near(t, r.Weights[1], .2)
	singular := [][]float64{{1, 1, 0}, {1, 1, 0}, {0, 0, 1}}
	r, err = HierarchicalRiskParity(singular)
	if err != nil {
		t.Fatal(err)
	}
	total := 0.
	for _, w := range r.Weights {
		if w < 0 || !stats.IsFinite(w) {
			t.Fatal(r)
		}
		total += w
	}
	near(t, total, 1)
	again, _ := HierarchicalRiskParity(singular)
	if !reflect.DeepEqual(r, again) {
		t.Fatal("unstable clustering ties")
	}
	if _, err = HierarchicalRiskParity([][]float64{{1, 2}, {2, 1}}); err == nil {
		t.Fatal("non PSD accepted")
	}
	if _, err = HierarchicalRiskParity([][]float64{{0, 0}, {0, 1}}); err == nil {
		t.Fatal("zero marginal variance accepted")
	}
}
