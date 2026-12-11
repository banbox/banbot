package pricing

import (
	"math"
	"testing"
)

func TestParseTenor(t *testing.T) {
	ok := map[string]float64{
		"1M": 1.0 / 12, "3m": 3.0 / 12, "6M": 0.5, "1Y": 1, "10Y": 10, "18M": 1.5, "1.5Y": 1.5,
		"2W": 2.0 / 52, "5D": 5.0 / 365, " 2y ": 2, "0.5Y": 0.5, "12M": 1,
	}
	for in, want := range ok {
		got, k := ParseTenor(in)
		if !k || math.Abs(got-want) > 1e-15 {
			t.Errorf("ParseTenor(%q) = %v, %v; want %v", in, got, k, want)
		}
	}
	for _, bad := range []string{"", "Y", "1", "1X", "-1Y", "0M", "abcM", "1.2.3Y", "NaNY", "InfY", "1 Q"} {
		if _, k := ParseTenor(bad); k {
			t.Errorf("ParseTenor(%q) should fail", bad)
		}
	}
}

func TestCurve(t *testing.T) {
	c, err := NewCurve(map[string]float64{"1Y": 0.02, "10Y": 0.03, "5Y": 0.025, "bogus": 0.5, "3M": 0.015, "2Z": 1, "7Y": math.NaN()})
	if err != nil {
		t.Fatal(err)
	}
	tn := c.Tenors()
	want := []float64{0.25, 1, 5, 10}
	if len(tn) != len(want) {
		t.Fatalf("tenors %v", tn)
	}
	for i := range want {
		if tn[i] != want[i] {
			t.Fatalf("tenors %v", tn)
		}
	}
	tn[0] = 99 // Tenors must return a copy
	if c.Tenors()[0] != 0.25 {
		t.Error("Tenors aliasing")
	}
	chk := func(years, want float64, wantOK bool) {
		t.Helper()
		got, ok := c.At(years)
		if ok != wantOK || (ok && math.Abs(got-want) > 1e-15) {
			t.Errorf("At(%v) = %v, %v; want %v, %v", years, got, ok, want, wantOK)
		}
	}
	chk(0.25, 0.015, true)
	chk(1, 0.02, true)
	chk(10, 0.03, true)
	chk(3, 0.0225, true) // midpoint of 1Y and 5Y
	chk(0.625, 0.0175, true)
	chk(0.1, 0, false)
	chk(10.01, 0, false)
	chk(math.NaN(), 0, false)
	if c.AtClamped(0.01) != 0.015 || c.AtClamped(30) != 0.03 || math.Abs(c.AtClamped(3)-0.0225) > 1e-15 {
		t.Error("AtClamped")
	}
	if y, ok := c.AtTenor("36M"); !ok || math.Abs(y-0.0225) > 1e-15 {
		t.Errorf("AtTenor 36M = %v %v", y, ok)
	}
	if _, ok := c.AtTenor("30Y"); ok {
		t.Error("AtTenor outside")
	}
	if _, ok := c.AtTenor("zz"); ok {
		t.Error("AtTenor bad")
	}
	if s, ok := BondSpread(0.0325, c, 3); !ok || math.Abs(s-0.01) > 1e-15 {
		t.Errorf("BondSpread = %v %v", s, ok)
	}
	if _, ok := BondSpread(0.03, c, 20); ok {
		t.Error("BondSpread outside curve")
	}
	if _, ok := BondSpread(0.03, nil, 3); ok {
		t.Error("BondSpread nil curve")
	}
}

func TestNewCurveErrorsAndSingle(t *testing.T) {
	if _, err := NewCurve(nil); err == nil {
		t.Error("empty curve")
	}
	if _, err := NewCurve(map[string]float64{"x": 1, "1Y": math.Inf(1)}); err == nil {
		t.Error("no usable point")
	}
	c, err := NewCurve(map[string]float64{"2Y": 0.03})
	if err != nil {
		t.Fatal(err)
	}
	if y, ok := c.At(2); !ok || y != 0.03 {
		t.Error("single point At")
	}
	if _, ok := c.At(1); ok {
		t.Error("single point outside")
	}
	// Duplicate tenor labels resolve deterministically ("1Y" > "12M" in string order).
	c, _ = NewCurve(map[string]float64{"12M": 0.01, "1Y": 0.02})
	if y, _ := c.At(1); y != 0.02 {
		t.Errorf("duplicate tenor kept %v", y)
	}
}
