package opt

import "testing"

// A run that processed no candle must say so through the same warnings as every other doubtful result.
func TestDetectDistortionsNoData(t *testing.T) {
	got := DetectDistortions(DistortionInput{NoBars: true, StartMS: 1, EndMS: 2})
	if len(got) != 1 || got[0].Code != DistNoData || got[0].Severity != SevHigh || got[0].MessageZh == "" {
		t.Fatalf("warnings = %+v", got)
	}
	if got := DetectDistortions(DistortionInput{}); len(got) != 0 {
		t.Fatalf("a run with data must not warn: %+v", got)
	}
}
