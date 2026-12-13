package catalog

import (
	"testing"

	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

// The rules of an instrument layer the market's `rules` patches around the instrument's stored overrides:
// class < stored rule_overrides < symbol.
func TestCatalogRuleSetAppliesMarketRulePatches(t *testing.T) {
	f := newTwoMarketFixture(t)
	ins, err := f.catalog.Resolve("AAPL")
	if err != nil || ins == nil {
		t.Fatalf("resolve AAPL: %v", err)
	}
	patch := func(text string) *rule.Patch {
		p, perr := profile.ParsePatch([]byte(text))
		if perr != nil {
			t.Fatal(perr)
		}
		return p
	}
	lot := func() float64 {
		t.Helper()
		f.catalog.SetRuleProfiles(nil, nil) // drop the cached rule sets
		rs, ruleErr := f.catalog.RuleSet(ins.ID)
		if ruleErr != nil {
			t.Fatal(ruleErr)
		}
		return rs.Sizing().Lot
	}
	base := lot()
	f.stocks.SetRulePatches(patch("{sizing: {lot: 11}}"), nil)
	if got := lot(); got != 11 {
		t.Fatalf("class lot = %v (base %v), want 11", got, base)
	}
	ins.RuleOverrides = `{sizing: {lot: 22}}`
	if got := lot(); got != 22 {
		t.Fatalf("stored lot = %v, want 22 over the class patch", got)
	}
	f.stocks.SetRulePatches(patch("{sizing: {lot: 11}}"), map[string]*rule.Patch{ins.Symbol: patch("{sizing: {lot: 33}}")})
	if got := lot(); got != 33 {
		t.Fatalf("symbol lot = %v, want 33 over the stored patch", got)
	}
	f.stocks.SetRulePatches(nil, nil)
	ins.RuleOverrides = ""
	if got := lot(); got != base {
		t.Fatalf("without patches lot = %v, want %v", got, base)
	}
}
