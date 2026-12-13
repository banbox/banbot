//go:build !race

package stratjs

import (
	"testing"
)

// Recorded bounds for the JS hot path (examples/ma_cross.js through the
// adapter) against the native Go DualMA callback over the same feed. Measured on
// the refactored path: ~4.0x and ~43 allocs/bar (the pre-refactor path was ~15x
// and 180 allocs). The bounds carry ~1.5x headroom so only real regressions trip.
const (
	maxJSNativeRatio   = 6.0
	maxJSAllocsPerBar  = 65
	ratioBenchAttempts = 5
)

func TestJSDualMAOverheadBound(t *testing.T) {
	if testing.Short() {
		t.Skip("benchmark-based guard")
	}
	// Interleaved pairs: each attempt measures JS then native back to back, so a
	// load burst on a shared machine hits both sides of that pair; the smallest
	// per-pair ratio is compared with the bound. Allocations are deterministic.
	ratio, jsNS, natNS := -1.0, 0.0, 0.0
	var jsAllocs int64
	for range ratioBenchAttempts {
		js := testing.Benchmark(func(b *testing.B) { benchDualMA(b, false) })
		nat := testing.Benchmark(func(b *testing.B) { benchDualMA(b, true) })
		jsAllocs = js.AllocsPerOp()
		if r := float64(js.NsPerOp()) / float64(nat.NsPerOp()); ratio < 0 || r < ratio {
			ratio, jsNS, natNS = r, float64(js.NsPerOp()), float64(nat.NsPerOp())
		}
	}
	t.Logf("js %.0f ns/bar (%d allocs), native %.0f ns/bar, ratio %.2fx", jsNS, jsAllocs, natNS, ratio)
	if ratio > maxJSNativeRatio {
		t.Fatalf("JS/native ratio %.2fx exceeds the recorded bound %.1fx", ratio, maxJSNativeRatio)
	}
	if jsAllocs > maxJSAllocsPerBar {
		t.Fatalf("JS allocs/bar %d exceeds the recorded bound %d", jsAllocs, maxJSAllocsPerBar)
	}
}
