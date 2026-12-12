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
// The instrument's own stored `rule_overrides` (rule.ParsePatch) sits between the two: class < stored < symbol.
type MarketRules struct {
	// Class is the patch of every instrument of the market.
	Class map[string]interface{} `yaml:"class,omitempty" mapstructure:"class"`
	// Symbols maps an instrument symbol (as listed by the venue, the key of `match.symbol`) to its patch.
	Symbols map[string]map[string]interface{} `yaml:"symbols,omitempty" mapstructure:"symbols"`
}

// Clone returns an independent copy.
func (r *MarketRules) Clone() *MarketRules {
	if r == nil {
		return nil
	}
	res := &MarketRules{Class: cloneStringMap(r.Class)}
	if r.Symbols != nil {
		res.Symbols = make(map[string]map[string]interface{}, len(r.Symbols))
		for symbol, patch := range r.Symbols {
			res.Symbols[symbol] = cloneStringMap(patch)
		}
	}
	return res
}

// Raw returns the class patch and the symbol patches as written (nil-safe); the `rule` package parses them
// (rule.ParseMarketPatches).
func (r *MarketRules) Raw() (class map[string]interface{}, symbols map[string]map[string]interface{}) {
	if r == nil {
		return nil, nil
	}
	return r.Class, r.Symbols
}
