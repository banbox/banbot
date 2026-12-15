package config

import "testing"

func TestNormalizePositionMode(t *testing.T) {
	for in, want := range map[string]string{"": "oneway", "oneway": "oneway", " One-Way ": "oneway", "net": "oneway", "hedge": "hedge", "dual": "hedge", "AUTO": "auto"} {
		if got, err := NormalizePositionMode(in); err != nil || got != want {
			t.Fatalf("%q: %q %v, want %q", in, got, err, want)
		}
	}
	if _, err := NormalizePositionMode("both"); err == nil {
		t.Fatal("an unknown mode must be refused")
	}
}

// An unset policy stays unset (the configuration dump and its hash do not change), a set one is canonical, an
// unknown one fails the configuration, and an unknown account reads as oneway.
func TestAccountPositionModePolicy(t *testing.T) {
	cfg := &Config{Accounts: map[string]*AccountConfig{"a": {}, "b": {PositionMode: "Hedge"}, "c": {PositionMode: "auto"}}}
	if err := cfg.normalizePositionModes(); err != nil {
		t.Fatal(err)
	}
	if cfg.Accounts["a"].PositionMode != "" || cfg.Accounts["b"].PositionMode != "hedge" {
		t.Fatalf("normalized: %+v %+v", cfg.Accounts["a"], cfg.Accounts["b"])
	}
	for name, want := range map[string]string{"a": "oneway", "b": "hedge", "c": "auto", "missing": "oneway"} {
		if got := cfg.PositionModeOf(name); got != want {
			t.Fatalf("%s: %q, want %q", name, got, want)
		}
	}
	bad := &Config{Accounts: map[string]*AccountConfig{"x": {PositionMode: "both"}}}
	if err := bad.normalizePositionModes(); err == nil {
		t.Fatal("an unknown position_mode must fail the configuration")
	}
}
