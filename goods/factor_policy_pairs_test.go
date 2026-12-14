package goods

import (
	"testing"

	"github.com/banbox/banbot/config"
)

// A factor policy names its own pairs (run_policy[].pairs, engine: factor). A configuration whose only policies
// are factor policies has no top-level pool, and the selection must still resolve their pairs instead of
// failing with "market X has no pairs or universe".
func TestSelectionReadsPairsOfFactorPolicies(t *testing.T) {
	env := newUniEnv(t)
	env.cfg.Markets = map[string]*config.MarketConfig{"crypto": env.cfg.Markets["crypto"]}
	env.cfg.Policies = []*config.RunPolicyConfig{{
		Name: "carry", Engine: config.EngineFactor, ExplicitEngine: true, StrategyID: "carry",
		Markets: []string{"crypto"}, Pairs: []string{"BTC/USDT:USDT", "ETH/USDT:USDT"},
	}}
	sel, err := env.refresh(30)
	if err != nil {
		t.Fatalf("factor-only configuration with run_policy pairs: %v", err)
	}
	wantSet(t, "carry", entryPairs(sel, "carry", "crypto"), "BTC/USDT:USDT", "ETH/USDT:USDT")
}

// A factor policy without pairs does not make the selection read the top-level pool when it is absent, and the
// pool is still read next to a factor policy that names pairs.
func TestSelectionFactorPolicyAndRootPool(t *testing.T) {
	env := newUniEnv(t)
	env.cfg.Pairs = []string{"SOL/USDT:USDT", "rb2605", "AAPL"}
	env.cfg.Policies = []*config.RunPolicyConfig{{
		Name: "carry", Engine: config.EngineFactor, ExplicitEngine: true, StrategyID: "carry",
		Markets: []string{"crypto"}, Pairs: []string{"BTC/USDT:USDT"},
	}}
	sel, err := env.refresh(30)
	if err != nil {
		t.Fatal(err)
	}
	wantSet(t, "carry", entryPairs(sel, "carry", "crypto"), "BTC/USDT:USDT")
	wantSet(t, "root", entryPairs(sel, "", "crypto"), "SOL/USDT:USDT")
}
