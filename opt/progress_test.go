package opt

import (
	"math"
	"testing"
)

// The replay is the last stage of the pipeline, so only past its boundary does progress measure simulated time.
func TestBacktestReplayFraction(t *testing.T) {
	if _, ok := BacktestReplayFraction(19.0 / 29); ok {
		t.Fatal("preparation stages are not replay")
	}
	got, ok := BacktestReplayFraction((19 + 5.0) / 29)
	if !ok || math.Abs(got-0.5) > 1e-9 {
		t.Fatalf("fraction = %v %v", got, ok)
	}
	if _, ok := BacktestReplayFraction(1); ok {
		t.Fatal("a finished run has no current date")
	}
}
