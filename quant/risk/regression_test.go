package risk

import (
	"math"
	"testing"
)

func TestLeastSquaresDependentExposureAndWeights(t *testing.T) {
	x := [][]float64{{1, 1, 2}, {1, 2, 4}, {1, 3, 6}, {1, 4, 8}}
	y := []float64{5, 8, 11, 14}
	coef, rank, err := LeastSquares(x, y, []float64{1, 2, 3, 4})
	if err != nil || rank != 2 || math.Abs(coef[0]-2) > 1e-10 || math.Abs(coef[1]-3) > 1e-10 || coef[2] != 0 {
		t.Fatalf("coef=%v rank=%d err=%v", coef, rank, err)
	}
	if _, _, err := LeastSquares(x, y, []float64{1, 0, 1, 1}); err == nil {
		t.Fatal("nonpositive WLS weights accepted")
	}
	if _, _, err := LeastSquares([][]float64{{1e300}}, []float64{1e300}, []float64{1e300}); err == nil {
		t.Fatal("weighted numerical overflow accepted")
	}
}
