package config

// MarketRules is `markets.<label>.rules`: the user's own rule patches for one market, written in the shape of a
// rule body of a profile (tradability, sizing, fees, margin, settlement, position, multiplier; see the `rule`
// package). Both layers sit above every profile layer and the venue facts:
//
//	markets:
//	  cn_stock:
//	    data: tushare
//	    rules:
//	      class: {sizing: {lot: 200}}                       # every instrument of the market
//	      symbols: {"600519": {tradability: {short_allowed: true}}}   # one instrument, wins over class
//
// The instrument's own stored `rule_overrides` (profile.ParsePatch) sits between the two: class < stored < symbol.
type MarketRules struct {
	// Class is the patch of every instrument of the market.
	Class map[string]interface{} `yaml:"class,omitempty" mapstructure:"class" doc:"Rule patch applied to every instrument of the market, written like a profile rule body (e.g. sizing: {lot: 200})." doc_zh:"对本市场所有品种生效的规则补丁，写法同 profile 规则体（如 sizing: {lot: 200}）"`
	// Symbols maps an instrument symbol (as listed by the venue, the key of `match.symbol`) to its patch.
	Symbols map[string]map[string]interface{} `yaml:"symbols,omitempty" mapstructure:"symbols" doc:"Rule patches per instrument symbol (case-sensitive, as listed by the venue); wins over class and the stored rule_overrides." doc_zh:"按品种代码（区分大小写）的规则补丁，优先级高于 class 与证券主表 rule_overrides"`
}

// Clone returns an independent copy.
func (r *MarketRules) Clone() *MarketRules {
	if r == nil {
		return nil
	}
	return cloneConfigValue(r).(*MarketRules)
}

// Raw returns the class patch and the symbol patches as written (nil-safe); the `rule` package parses them
// (profile.ParseMarketPatches).
func (r *MarketRules) Raw() (class map[string]interface{}, symbols map[string]map[string]interface{}) {
	if r == nil {
		return nil, nil
	}
	return r.Class, r.Symbols
}
