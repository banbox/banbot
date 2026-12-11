package examples

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
)

func TestExamplesAreRegisteredInTheExamplesGroup(t *testing.T) {
	for _, name := range []string{"examples:ma_cross", "examples:quality_stock"} {
		factory, ok := strat.GetStrategyFactory(name)
		if !ok {
			t.Fatalf("%s is not registered", name)
		}
		stg := factory(&config.RunPolicyConfig{Name: name})
		if stg == nil || stg.OnBar == nil || stg.OnEvent == nil {
			t.Fatalf("%s: strategy without OnBar/OnEvent", name)
		}
	}
}

func TestMACrossParams(t *testing.T) {
	stg := MACross(&config.RunPolicyConfig{Params: map[string]float64{"fast": 3, "slow": 9}})
	if stg.WarmupNum != 11 {
		t.Fatalf("warm-up %d, want slow+2", stg.WarmupNum)
	}
	defer func() {
		if _, ok := config.AsBadParamError(recover()); !ok {
			t.Fatal("fast >= slow must be a bad parameter error")
		}
	}()
	MACross(&config.RunPolicyConfig{Name: "bad", Params: map[string]float64{"fast": 9, "slow": 3}})
}

func TestContinuousDemoSnippet(t *testing.T) {
	if st := ContinuousDemo(&config.RunPolicyConfig{}); st == nil || st.OnBar == nil || st.OnEvent == nil {
		t.Fatal("the documented continuous-futures strategy does not build")
	}
}
