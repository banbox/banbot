package config

import "testing"

func TestStratPerfDefaultsConsistentAcrossPaths(t *testing.T) {
	zero := &StratPerfConfig{}
	zero.Validate()
	want := StratPerfConfig{MinOdNum: 5, MaxOdNum: 30, MinJobNum: 10, MidWeight: 0.3, BadWeight: 0.15}
	if *zero != want {
		t.Fatalf("zero defaults = %+v, want %+v", *zero, want)
	}
	low := &StratPerfConfig{MinOdNum: 1, MaxOdNum: 2, MinJobNum: 3, MidWeight: 0.2, BadWeight: 0.1}
	low.Validate()
	if low.MinOdNum != 5 || low.MaxOdNum != 8 || low.MinJobNum != 7 || low.MidWeight != 0.2 || low.BadWeight != 0.1 {
		t.Fatalf("floors not applied: %+v", *low)
	}
}
