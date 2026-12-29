package portfolio

import (
	"math"
	"testing"
)

func TestAccountDrawdownCountsTheStartingBalance(t *testing.T) {
	pct, val := accountDrawdown([]float64{-10}, 1000)
	if val != 10 || math.Abs(pct-0.01) > 1e-12 {
		t.Fatalf("drawdown = %v (%v), want 10 (1%%)", val, pct)
	}
	if pct, val = accountDrawdown([]float64{50, -10}, 1000); val != 10 || math.Abs(pct-10.0/1050) > 1e-12 {
		t.Fatalf("drawdown after a gain = %v (%v)", val, pct)
	}
	if pct, val = accountDrawdown(nil, 1000); val != 0 || pct != 0 {
		t.Fatalf("drawdown without trades = %v (%v)", val, pct)
	}
}
