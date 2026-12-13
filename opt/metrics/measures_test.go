package metrics

import (
	"math"
	"testing"
)

// A range shorter than one sampling period used to divide by zero on arm64.
func TestCalcMeasuresByRealShortRange(t *testing.T) {
	real := []float64{100, 101, 102, 103}
	for _, rangeSecs := range []int64{0, 1} {
		sharpe, sortino, err := CalcMeasuresByReal(real, rangeSecs, "1d", 365, 0)
		if err != nil || sharpe != 0 || sortino != 0 {
			t.Fatalf("range %d: got %v %v %v", rangeSecs, sharpe, sortino, err)
		}
	}
	sharpe, sortino, err := CalcMeasuresByReal(real, 3600, "1d", 365, 0)
	if err != nil || math.IsNaN(sharpe) || math.IsInf(sharpe, 0) || math.IsNaN(sortino) || math.IsInf(sortino, 0) {
		t.Fatalf("intraday range: got %v %v %v", sharpe, sortino, err)
	}
}

func TestMeasuresByOrderCurveEmptyCurve(t *testing.T) {
	sharpe, sortino, err := MeasuresByCurve(nil, 252)
	if err != nil || sharpe != 0 || sortino != 0 {
		t.Fatalf("empty curve = %v %v %v, want 0 0 nil", sharpe, sortino, err)
	}
}
