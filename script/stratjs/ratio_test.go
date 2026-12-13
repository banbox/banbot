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
	ratioBenchAttempts = 3
)

func TestJSDualMAOverheadBound(t *testing.T) {
	if testing.Short() {
		t.Skip("benchmark-based guard")
	}
	// Best-of-N per side filters scheduler noise on a shared machine.
	best := func(native bool) (ns float64, allocs int64) {
		ns = -1
		for range ratioBenchAttempts {
			r := testing.Benchmark(func(b *testing.B) { benchDualMA(b, native) })
			if v := float64(r.NsPerOp()); ns < 0 || v < ns {
				ns = v
			}
			allocs = r.AllocsPerOp()
		}
		return
	}
	jsNS, jsAllocs := best(false)
	natNS, _ := best(true)
	ratio := jsNS / natNS
	t.Logf("js %.0f ns/bar (%d allocs), native %.0f ns/bar, ratio %.2fx", jsNS, jsAllocs, natNS, ratio)
	if ratio > maxJSNativeRatio {
		t.Fatalf("JS/native ratio %.2fx exceeds the recorded bound %.1fx", ratio, maxJSNativeRatio)
	}
	if jsAllocs > maxJSAllocsPerBar {
		t.Fatalf("JS allocs/bar %d exceeds the recorded bound %d", jsAllocs, maxJSAllocsPerBar)
	}
}
