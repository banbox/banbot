package rule

import (
	"math"
	"math/big"
	"testing"
)

func rat(t testing.TB, s string) *big.Rat {
	t.Helper()
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		t.Fatalf("bad decimal %q", s)
	}
	return r
}

// gridPoint is the float nearest to the exact decimal k × step.
func gridPoint(step *big.Rat, k *big.Int) float64 {
	f, _ := new(big.Rat).Mul(step, new(big.Rat).SetInt(k)).Float64()
	return f
}

// floorSteps is floor(v / step) in exact arithmetic.
func ratFloor(v, step *big.Rat) *big.Int {
	q := new(big.Rat).Quo(v, step)
	return new(big.Int).Div(q.Num(), q.Denom()) // Euclidean division floors for a positive divisor
}

var gridSteps = []string{"0.000000001", "0.00000001", "0.001", "0.01", "0.05", "1", "100"}

// Values on a grid point, and values carrying a few ulps of float noise around it, snap to
// that grid point in every direction; values a quarter step off move by direction. The
// result is always the float nearest to the exact decimal grid point.
// Typical float64 inputs: the decimal the caller meant is what gets snapped.
// Steps from 1e-12 to 1e6 against values from 1e-9 to 1e12: results stay within one step of
// the input, are ordered, and snapping a snapped value changes nothing.
// The callers of the grid on a 1e-9 fractional share step.
// Fee rounding uses the same tolerance: float noise on a large amount is not a cent.
// A lot is a multiple of a much finer quantity step even though lot / step is not an exact
// float (1 / 1e-9 = 999999999.9999999); a real mismatch is still rejected.
func TestGridSnapMultiples(t *testing.T) {
	counts := []int64{1, 3, 7, 29, 12345, 1234567, 123456789, 1234500000, 999999999999, 123456789012345}
	for _, ss := range gridSteps {
		step := rat(t, ss)
		sf, _ := step.Float64()
		g := newGrid(sf)
		for _, k := range counts {
			kk := big.NewInt(k)
			at := gridPoint(step, kk)
			if at < 1e-9 || at > 1e12 {
				continue
			}
			below, above := gridPoint(step, big.NewInt(k-1)), gridPoint(step, big.NewInt(k+1))
			check := func(name string, v, floor, ceil, round float64) {
				t.Helper()
				if got := g.floor(v); got != floor {
					t.Errorf("step %s: floor(%s %v) = %v, want %v", ss, name, v, got, floor)
				}
				if got := g.ceil(v); got != ceil {
					t.Errorf("step %s: ceil(%s %v) = %v, want %v", ss, name, v, got, ceil)
				}
				if got := g.near(v); got != round {
					t.Errorf("step %s: near(%s %v) = %v, want %v", ss, name, v, got, round)
				}
			}
			check("exact", at, at, at, at)
			lo, hi := at, at
			for i := 1; i <= 4; i++ {
				lo, hi = math.Nextafter(lo, 0), math.Nextafter(hi, math.Inf(1))
				if i == 1 || i == 4 {
					check("ulp-", lo, at, at, at)
					check("ulp+", hi, at, at, at)
				}
			}
			// A quarter step must be far above the float spacing of the value to be a real offset.
			if sf/4 < 1024*(hi-at) {
				continue
			}
			check("just below", at-sf/4, below, at, at)
			check("just above", at+sf/4, at, above, at)
			check("below half", at-sf*0.51, below, at, below)
			check("above half", at+sf*0.51, at, above, above)
		}
	}
}

func TestGridSnapArtefacts(t *testing.T) {
	a, b, c := 0.1, 0.2, 1.1
	vals := []struct {
		v     float64
		meant string
	}{
		{a + b, "0.3"},   // 0.30000000000000004
		{c * 3, "3.3"},   // 3.3000000000000003
		{1 - 0.9, "0.1"}, // 0.09999999999999998
		{1.2345, "1.2345"},
		{123456.789, "123456.789"},
		{0.07, "0.07"},
		{4.35, "4.35"},
		{1234.5678, "1234.5678"},
		{99999.99, "99999.99"},
		{250, "250"},
	}
	for _, ss := range gridSteps {
		step := rat(t, ss)
		sf, _ := step.Float64()
		g := newGrid(sf)
		for _, c := range vals {
			meant := rat(t, c.meant)
			k := ratFloor(meant, step)
			floor := gridPoint(step, k)
			ceil, round := floor, floor
			if rem := new(big.Rat).Sub(meant, new(big.Rat).Mul(step, new(big.Rat).SetInt(k))); rem.Sign() != 0 {
				ceil = gridPoint(step, new(big.Int).Add(k, big.NewInt(1)))
				if rem.Cmp(new(big.Rat).Quo(step, big.NewRat(2, 1))) >= 0 {
					round = ceil
				}
			}
			if got := g.floor(c.v); got != floor {
				t.Errorf("step %s: floor(%v) = %v, want %v", ss, c.v, got, floor)
			}
			if got := g.ceil(c.v); got != ceil {
				t.Errorf("step %s: ceil(%v) = %v, want %v", ss, c.v, got, ceil)
			}
			if got := g.near(c.v); got != round {
				t.Errorf("step %s: near(%v) = %v, want %v", ss, c.v, got, round)
			}
		}
	}
}

func TestGridSnapRange(t *testing.T) {
	mantissas := []float64{1, 1.2345, 2.5, 3.3333333333333335, 7.000000001, 9.999999999}
	for se := -12; se <= 6; se++ {
		for _, sm := range []float64{1, 2, 5, 2.5} {
			step := sm * math.Pow10(se)
			g := newGrid(step)
			for ve := -9; ve <= 11; ve++ {
				for _, m := range mantissas {
					v := m * math.Pow10(ve)
					f, c, n := g.floor(v), g.ceil(v), g.near(v)
					slack := step*1e-6 + v*1e-14
					if f > v+slack || v-f > step+slack || c < v-slack || c-v > step+slack || f > c || n < f || n > c {
						t.Fatalf("step %v value %v: floor %v near %v ceil %v", step, v, f, n, c)
					}
					if c-f > step+slack {
						t.Fatalf("step %v value %v: floor %v and ceil %v are more than a step apart", step, v, f, c)
					}
					for _, p := range []float64{f, c, n} {
						if g.floor(p) != p || g.ceil(p) != p || g.near(p) != p {
							t.Fatalf("step %v value %v: %v is not stable: floor %v ceil %v near %v", step, v, p, g.floor(p), g.ceil(p), g.near(p))
						}
					}
				}
			}
		}
	}
	// No grid: the value passes through.
	if g := newGrid(0); g.floor(1.2345) != 1.2345 || g.ceil(1.2345) != 1.2345 || g.near(1.2345) != 1.2345 {
		t.Fatal("zero step must leave the value unchanged")
	}
}

func TestGridSnapNoAlloc(t *testing.T) {
	g := newGrid(1e-9)
	var sink float64
	if n := testing.AllocsPerRun(100, func() { sink += g.floor(1.2345) + g.ceil(1.2345) + g.near(1.2345) }); n != 0 {
		t.Fatalf("grid snapping allocates %v times", n)
	}
	_ = sink
}

func BenchmarkGridSnap(b *testing.B) {
	g, sum := newGrid(1e-9), 0.0
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sum += g.floor(1.2345) + g.ceil(123456.789) + g.near(0.30000000000000004)
	}
	_ = sum
}
