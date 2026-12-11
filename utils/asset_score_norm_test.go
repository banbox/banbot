package utils

import "testing"

// NormalizeFloat64 keeps the order of the input and lands every value inside (0, 1]
func TestNormalizeFloat64KeepsOrderInUnitRange(t *testing.T) {
	in := []float64{-5, 10, 0, 20, 15}
	out := NormalizeFloat64(in, 0.3)
	if len(out) != len(in) {
		t.Fatalf("len %d", len(out))
	}
	for i, v := range out {
		if v <= 0 || v > 1 {
			t.Fatalf("out[%d]=%v outside (0,1]", i, v)
		}
		for j := range in {
			if (in[i] < in[j]) != (out[i] < out[j]) {
				t.Fatalf("order changed: in %v out %v", in, out)
			}
		}
	}
	if out[3] < 0.99 || out[0] < 0.2 || out[0] > 0.24 {
		t.Fatalf("unexpected range: %v", out)
	}
}
