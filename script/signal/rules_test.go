package signal

import (
	"testing"
)

// Activation values the runner could not honour are refused when the script is applied.
func TestActivationValuesTheRunnerCannotHonourAreRefused(t *testing.T) {
	base := func() Spec {
		return sigSpec("a", "h", okCall(nil), func(s *Spec) { s.Meta.Params = map[string]any{"len": 1} })
	}
	if _, _, err := resolveTriggers(base()); err != nil {
		t.Fatal(err)
	}
	for name, mod := range map[string]func(*Activation){
		"unknown param":            func(a *Activation) { a.Params = map[string]any{"nope": 1} },
		"tick too fast":            func(a *Activation) { a.TickMS = 500 },
		"unknown order event":      func(a *Activation) { a.OrderEvents = []string{"cancel"} },
		"bad filter side":          func(a *Activation) { a.OrderFilter = &OrderFilter{Side: "up"} },
		"positions with a symbol":  func(a *Activation) { a.Pairs = []string{PairsPositions, "BTC/USDT"} },
		"max_fires without window": func(a *Activation) { a.Limits.MaxFires = 1 },
		"negative cooldown":        func(a *Activation) { a.Limits.CooldownSec = -1 },
	} {
		spec := base()
		mod(&spec.Act)
		if _, _, err := resolveTriggers(spec); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
