package config

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/market/rule/profile"
)

const marketRulesYAML = `
base_currency: CNY
markets:
  cn_stock:
    data: tushare
    rules:
      class: {sizing: {lot: 200}}
      symbols:
        "600519.SH": {tradability: {short_allowed: true}}
`

// `markets.<label>.rules` loads through the runtime entry point, keeps the case of symbols, parses into rule
// patches and survives Clone.
func TestMarketRulesLoadAndClone(t *testing.T) {
	snap, err := loadMarketsYAML(t, marketRulesYAML)
	if err != nil {
		t.Fatal(err)
	}
	market := snap.View().Markets["cn_stock"]
	if market.Rules == nil {
		t.Fatal("rules were not loaded")
	}
	rawClass, rawSymbols := market.Rules.Raw()
	class, symbols, perr := profile.ParseMarketPatches("markets.cn_stock.rules", rawClass, rawSymbols)
	if perr != nil || class == nil || symbols["600519.SH"] == nil || len(symbols) != 1 {
		t.Fatalf("patches = %v %v %v", class, symbols, perr)
	}
	if !strings.Contains(class.String(), "lot: 200") {
		t.Fatalf("class patch = %q", class.String())
	}
	clone := market.Clone()
	clone.Rules.Class["sizing"].(map[string]interface{})["lot"] = 1
	rawClass, rawSymbols = market.Rules.Raw()
	if got, _, _ := profile.ParseMarketPatches("x", rawClass, rawSymbols); !strings.Contains(got.String(), "lot: 200") {
		t.Fatal("Clone shares the rules maps")
	}
}

func TestMarketRulesAreValidated(t *testing.T) {
	cases := map[string]string{
		"unknown rule key":   "rules: {class: {sizng: {lot: 1}}}",
		"unknown rules key":  "rules: {klass: {sizing: {lot: 1}}}",
		"empty symbol patch": "rules: {symbols: {AAA: {}}}",
		"invalid value":      "rules: {class: {sizing: {lot: abc}}}",
	}
	for name, rules := range cases {
		_, err := loadMarketsYAML(t, "base_currency: CNY\nmarkets:\n  cn_stock:\n    data: tushare\n    "+rules+"\n")
		if err == nil || !strings.Contains(err.Message(), "rules") {
			t.Fatalf("%s: %v", name, err)
		}
	}
}
