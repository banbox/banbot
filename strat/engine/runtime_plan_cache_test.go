package engine

import (
	"testing"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/config"
)

// A state owns the policy of its cached strategies: an equivalent policy hits
// the cache and neither caller pointer is retained.
func TestNewStrategyCacheHitKeepsStateOwnedPolicy(t *testing.T) {
	const name = "runtime_plan_cache_policy_fixture"
	strat.RegisterStrategy(name, func(*config.RunPolicyConfig) *strat.TradeStrat { return &strat.TradeStrat{} })
	t.Cleanup(func() { strat.UnregisterStrategy(name) })

	firstPolicy := &config.RunPolicyConfig{Name: name, Params: map[string]float64{}}
	secondPolicy := firstPolicy.Clone()
	state := NewState()
	first := state.NewStrategy(firstPolicy)
	second := state.NewStrategy(secondPolicy)
	if first != second {
		t.Fatal("equivalent policy did not hit the strategy cache")
	}
	if second.Policy == firstPolicy || second.Policy == secondPolicy || second.Policy.ToYaml() != secondPolicy.ToYaml() {
		t.Fatal("cached strategy does not own an equivalent private RunPolicyConfig")
	}
	if other := NewState().NewStrategy(firstPolicy); other == first {
		t.Fatal("two states shared one strategy instance")
	}
}
