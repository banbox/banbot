package stats

import (
	"encoding/json"
	"math"
	"os"
	"testing"
)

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

// The v0.9.x scale typo (1e5 instead of 1e-5) is kept only for bt_legacy_stability: the fixture is the equity curve
// and the stability score a v0.9.7 backtest recorded in its detail.json.
func TestCalcAssetStabilityScoreV09ReproducesV097(t *testing.T) {
	raw, err := os.ReadFile("testdata/v0.9.7_stability.json")
	if err != nil {
		t.Fatal(err)
	}
	var fx struct {
		Real      []float64 `json:"real"`
		Stability float64   `json:"stability"`
	}
	if err := json.Unmarshal(raw, &fx); err != nil {
		t.Fatal(err)
	}
	if got := CalcAssetStabilityScoreV09(fx.Real, 0); math.Abs(got-fx.Stability) > 1e-9 {
		t.Fatalf("v0.9 stability = %v, v0.9.7 recorded %v", got, fx.Stability)
	}
	if got := CalcAssetStabilityScore(fx.Real, 0); got < 0.99 {
		t.Fatalf("current stability of a steadily rising curve = %v", got)
	}
}
