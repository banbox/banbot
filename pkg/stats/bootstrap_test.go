package stats

import (
	"math"
	"testing"
)

func TestAnnualSharpeMatchesSharpeRatioBy(t *testing.T) {
	returns := []float64{0.01, -0.005, 0.02, 0, 0.003, -0.012, 0.007}
	want, err := SharpeRatioBy(returns, 0, 365, true)
	if err != nil {
		t.Fatal(err)
	}
	if got := AnnualSharpe(returns, 365); math.Abs(got-want) > 1e-9 {
		t.Fatalf("AnnualSharpe=%v want %v", got, want)
	}
	for _, flat := range [][]float64{nil, {0.1}, {0, 0, 0}, {0.001, 0.001, 0.001, 0.001, 0.001, 0.001, 0.001}} {
		if got := AnnualSharpe(flat, 365); got != 0 {
			t.Fatalf("AnnualSharpe(%v)=%v want 0", flat, got)
		}
	}
}

// Worked by hand. Two returns a=0.01, b=0.03 in blocks of one: a resample is (a,a), (b,b) with probability 1/4 each
// (no variance, Sharpe 0) or a mix with probability 1/2, mean 0.02 and population std 0.01, Sharpe 2*sqrt(365).
// The 5th percentile is therefore 0 and the 95th 2*sqrt(365).
func TestBlockBootstrapSharpeHandSample(t *testing.T) {
	lower, upper, ok := BlockBootstrapSharpe([]float64{0.01, 0.03}, 365, 1, 1000, 42, 0.9)
	if !ok || lower != 0 || math.Abs(upper-2*math.Sqrt(365)) > 1e-9 {
		t.Fatalf("lower=%v upper=%v ok=%v", lower, upper, ok)
	}
}

// One block as long as the series: every resample is a rotation of it, so both bounds are the observed Sharpe.
func TestBlockBootstrapSharpeFullBlock(t *testing.T) {
	returns := []float64{0.01, -0.02, 0.03, 0.005, -0.001}
	point := AnnualSharpe(returns, 252)
	lower, upper, ok := BlockBootstrapSharpe(returns, 252, len(returns), 200, 1, 0.9)
	if !ok || math.Abs(lower-point) > 1e-9 || math.Abs(upper-point) > 1e-9 {
		t.Fatalf("lower=%v upper=%v point=%v", lower, upper, point)
	}
}

func TestBlockBootstrapSharpeIsReproducible(t *testing.T) {
	returns := make([]float64, 120)
	for i := range returns {
		returns[i] = math.Sin(float64(i)*1.7)/100 + 0.001
	}
	block := BootstrapBlockLen(len(returns))
	l1, u1, _ := BlockBootstrapSharpe(returns, 365, block, 1000, 42, 0.9)
	l2, u2, _ := BlockBootstrapSharpe(returns, 365, block, 1000, 42, 0.9)
	if block != 5 || l1 != l2 || u1 != u2 || l1 >= u1 {
		t.Fatalf("block=%d bounds %v %v / %v %v", block, l1, u1, l2, u2)
	}
	for _, bad := range [][4]float64{{0, 10, 0.9, 120}, {1, 0, 0.9, 120}, {1, 10, 1, 120}, {1, 10, 0.9, 1}} {
		if _, _, ok := BlockBootstrapSharpe(returns[:int(bad[3])], 365, int(bad[0]), int(bad[1]), 1, bad[2]); ok {
			t.Fatalf("accepted %v", bad)
		}
	}
}
