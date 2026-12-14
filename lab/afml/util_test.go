package afml

import (
	"math"
	"testing"

	"github.com/banbox/banbot/pkg/stats"
)

func afmlNear(t *testing.T, got, want float64) {
	t.Helper()
	if !stats.IsFinite(got) || !stats.IsFinite(want) || math.Abs(got-want) > 1e-10 {
		t.Fatalf("got %.14g want %.14g", got, want)
	}
}

func closeTo(t *testing.T, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-10*math.Max(1, math.Abs(want)) {
		t.Fatalf("got %.15g want %.15g", got, want)
	}
}
