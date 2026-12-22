package entry

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/dnum"
)

// Several plain time-series policies without capital_weight used to claim the whole account each, so the live
// capital bootstrap refused to start ("strategy capital exceeds actual settled cash").
func TestTSPolicyCapitalSplitsAccountWithoutWeights(t *testing.T) {
	u := &config.Config{}
	for _, name := range []string{"a:one", "a:two", "a:three"} {
		u.Policies = append(u.Policies, &config.RunPolicyConfig{Name: name, Engine: config.EngineTimeSeries})
	}
	total := dnum.Zero
	for _, p := range u.Policies {
		total = total.Add(tsPolicyCapital(u, p, config.DefAcc, 10000))
	}
	nav := dnum.NewFromInt(10000)
	if total.GreaterThan(nav) || nav.Sub(total).GreaterThan(dnum.NewFromInt(1)) {
		t.Fatalf("strategy capital sum %s, account %s", total, nav)
	}

	single := &config.Config{Policies: u.Policies[:1]}
	if got := tsPolicyCapital(single, single.Policies[0], config.DefAcc, 10000); !got.Equal(nav) {
		t.Fatalf("an exclusive strategy keeps the whole account, got %s", got)
	}
	weight := 0.25
	u.Policies[0].CapitalWeight = &weight
	if got := tsPolicyCapital(u, u.Policies[0], config.DefAcc, 10000); !got.Equal(dnum.NewFromInt(2500)) {
		t.Fatalf("declared weight ignored, got %s", got)
	}
}
