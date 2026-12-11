package config

import (
	"fmt"
	"slices"
	"strings"

	"github.com/banbox/banbot/rule"
	"gopkg.in/yaml.v3"
)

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

func parseRulePatch(path string, body map[string]interface{}) (*rule.Patch, error) {
	if len(body) == 0 {
		return nil, nil
	}
	data, err := yaml.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	patch, err := rule.ParsePatch(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return patch, nil
}

// Patches parses the layers: the class patch (nil = none) and the symbol patches. Unknown rule keys and invalid
// values are errors, so a misspelt override never silently does nothing.
func (r *MarketRules) Patches(path string) (class *rule.Patch, symbols map[string]*rule.Patch, err error) {
	if r == nil {
		return nil, nil, nil
	}
	if class, err = parseRulePatch(path+".class", r.Class); err != nil {
		return nil, nil, err
	}
	for _, symbol := range slices.Sorted(mapKeys(r.Symbols)) {
		if strings.TrimSpace(symbol) == "" {
			return nil, nil, fmt.Errorf("%s.symbols: an empty symbol", path)
		}
		patch, perr := parseRulePatch(path+".symbols."+symbol, r.Symbols[symbol])
		if perr != nil {
			return nil, nil, perr
		}
		if patch == nil {
			return nil, nil, fmt.Errorf("%s.symbols.%s: the patch is empty", path, symbol)
		}
		if symbols == nil {
			symbols = make(map[string]*rule.Patch, len(r.Symbols))
		}
		symbols[symbol] = patch
	}
	return class, symbols, nil
}

func mapKeys[V any](m map[string]V) func(func(string) bool) {
	return func(yield func(string) bool) {
		for key := range m {
			if !yield(key) {
				return
			}
		}
	}
}
