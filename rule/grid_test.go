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

// Typical float64 inputs: the decimal the caller meant is what gets snapped.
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

// Steps from 1e-12 to 1e6 against values from 1e-9 to 1e12: results stay within one step of
// the input, are ordered, and snapping a snapped value changes nothing.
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

// The callers of the grid on a 1e-9 fractional share step.
func TestFineStepCallers(t *testing.T) {
	spec := usStock
	spec.Lot, spec.QtyStep, spec.Fractional, spec.MinQty, spec.Tick = 1, 1e-9, true, 1e-9, 0.01
	us := resolve(t, "us_stock", spec)
	for _, q := range []float64{1.2345, 0.3, 123456.789, 1e-9, 0.123456789, 4.35} {
		if got, why := us.RoundQty(true, q, 0); got != q || why != OK {
			t.Errorf("open %v = %v (%v)", q, got, why)
		}
		if got, why := us.RoundQty(false, q, 1e6); got != q || why != OK {
			t.Errorf("reduce %v = %v (%v)", q, got, why)
		}
	}
	if got, why := us.RoundQty(true, 1.23456789049, 0); got != 1.23456789 || why != OK {
		t.Errorf("open 1.23456789049 = %v (%v), want 1.23456789", got, why)
	}
	// Below the minimum quantity even though the minimum is as small as the old absolute epsilon.
	spec.MinQty = 5e-9
	if got, why := resolve(t, "us_stock", spec).RoundQty(true, 2e-9, 0); got != 0 || why != BelowMinQty {
		t.Errorf("open 2e-9 with min 5e-9 = %v (%v), want BelowMinQty", got, why)
	}
	// cost / price lands a hair under the grid point: 37.035 / 30 = 1.2344999999999997.
	if got, why := us.QtyFromCost(Buy, 37.035, 30, 0); got != 1.2345 || why != OK {
		t.Errorf("QtyFromCost(37.035, 30) = %v (%v), want 1.2345", got, why)
	}
	for _, c := range []struct {
		price float64
		side  Side
		want  float64
	}{{123456.789, Buy, 123456.78}, {123456.789, Sell, 123456.79}, {123456.78, Sell, 123456.78}, {123456.79, Buy, 123456.79}, {4.35, Buy, 4.35}, {4.35, Sell, 4.35}, {0.07, Sell, 0.07}} {
		if got, why := us.RoundPrice(c.price, c.side); got != c.want || why != OK {
			t.Errorf("RoundPrice(%v, %v) = %v (%v), want %v", c.price, c.side, got, why, c.want)
		}
	}
}

// Fee rounding uses the same tolerance: float noise on a large amount is not a cent.
func TestFeeRoundLargeAmount(t *testing.T) {
	cases := []struct {
		mode           string
		rate, notional float64
		want           float64
	}{
		{"up", 0.001, 12345678900, 12345678.9},  // ×100 = 1234567890.0000000373
		{"up", 0.00002, 2.1e10, 420000},         // ×100 = 42000000.00000001
		{"up", 0.001, 12345678901, 12345678.91}, // a real fraction of a cent still rounds up
		{"down", 0.001, 12345678900, 12345678.9},
		{"down", 0.001, 12345678909, 12345678.9},
		{"nearest", 0.001, 12345678905, 12345678.91}, // half a cent rounds away from zero
		{"nearest", 0.001, 12345678904, 12345678.9},
		{"nearest", 0.01, 100.5, 1.01}, // 1.005 × 100 = 100.49999999999999
	}
	for _, c := range cases {
		r := NewEmptyResolver()
		if err := r.Load([]byte("name: p\ndefault:\n  fees: [{name: a, rate: " + big.NewFloat(c.rate).Text('f', 8) + ", round: 2, round_mode: " + c.mode + "}]")); err != nil {
			t.Fatal(err)
		}
		rs, err := r.Resolve("p", &Spec{Symbol: "S", Base: "B", Quote: "Q", Settle: "Q"})
		if err != nil {
			t.Fatal(err)
		}
		if got := rs.Fee(Fill{Side: Buy, Price: c.notional, Qty: 1}, nil).Total; got != c.want {
			t.Errorf("%s: fee of %v at %v = %v, want %v", c.mode, c.notional, c.rate, got, c.want)
		}
	}
}

// A lot is a multiple of a much finer quantity step even though lot / step is not an exact
// float (1 / 1e-9 = 999999999.9999999); a real mismatch is still rejected.
func TestLotMultipleOfFineStep(t *testing.T) {
	spec := hkStock
	spec.Lot, spec.QtyStep = 1, 1e-9
	if _, err := newResolver(t).Resolve("hk_stock", &spec); err != nil {
		t.Errorf("lot 1 on a 1e-9 step: %v", err)
	}
	spec.Lot, spec.QtyStep = 1000, 1e-9
	if _, err := newResolver(t).Resolve("hk_stock", &spec); err != nil {
		t.Errorf("lot 1000 on a 1e-9 step: %v", err)
	}
	spec.Lot, spec.QtyStep = 100, 30
	if _, err := newResolver(t).Resolve("hk_stock", &spec); err == nil {
		t.Error("lot 100 on a step of 30 must be rejected")
	}
}

func BenchmarkGridSnap(b *testing.B) {
	g, sum := newGrid(1e-9), 0.0
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sum += g.floor(1.2345) + g.ceil(123456.789) + g.near(0.30000000000000004)
	}
	_ = sum
}
