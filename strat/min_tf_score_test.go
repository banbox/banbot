package strat

import (
	"testing"

	"github.com/banbox/banbot/config"
)

// A policy may keep a fixed universe whole: min_tf_score replaces the strategy threshold, including with 0.
func TestPolicyMinTfScoreOverridesStrategyThreshold(t *testing.T) {
	const name = "mintfscore:demo"
	AddStratGroup("mintfscore", map[string]FuncMakeStrat{
		"demo": func(*config.RunPolicyConfig) *TradeStrat { return &TradeStrat{} },
	})
	scores := map[string]float64{"5m": 0.736}
	zero := 0.0
	for _, test := range []struct {
		override *float64
		want     string
	}{{nil, ""}, {&zero, "5m"}} {
		state := NewState()
		policy := &config.RunPolicyConfig{Name: name, RunTimeframes: []string{"5m"}, MinTfScore: test.override}
		got := state.NewStrategy(policy.Clone()).pickTimeFrame("CRV/USDT:USDT", scores)
		if got != test.want {
			t.Fatalf("override %v: timeframe = %q, want %q", test.override, got, test.want)
		}
	}
}
