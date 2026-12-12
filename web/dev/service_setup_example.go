package dev

import (
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/banbox/banbot/web/workspace/setup"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	banutils "github.com/banbox/banexg/utils"
)

func setupCurrencies(input string) []string {
	var result []string
	for value := range strings.SplitSeq(input, ",") {
		value = strings.TrimSpace(value)
		if !setupName.MatchString(value) {
			return nil
		}
		result = append(result, value)
	}
	return result
}

func (d *setupDraft) starterFields() []setupField {
	policy, _ := d.lookup("run_policy")
	if policy != nil && len(policy.Content) != 0 {
		return nil
	}
	strategies := slices.Sorted(maps.Keys(strat.SnapshotStrategyFactories()))
	if len(strategies) == 0 {
		return nil
	}
	fields := []setupField{
		{Key: "starter.strategy", Kind: "select", Group: "starter", Effect: "next_run", Options: strategies},
		{Key: "starter.pair", Kind: "text", Group: "starter", Effect: "next_run"},
		{Key: "starter.timeframe", Kind: "text", Group: "starter", Effect: "next_run", Value: "5m"},
	}
	if wallet, _ := d.lookup("wallet_amounts"); wallet == nil || len(wallet.Content) == 0 {
		fields = append(fields, setupField{Key: "starter.balance", Kind: "number", Group: "starter", Effect: "next_run"})
	}
	return fields
}

var starterPair = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,79}$`)

func (d *setupDraft) applyStarter(fields []setupField, changes map[string]any, invalid map[string]string) int {
	used := 0
	for _, field := range fields {
		if _, found := changes[field.Key]; found {
			used++
		}
	}
	if used == 0 {
		return 0
	}
	strategy, _ := changes["starter.strategy"].(string)
	pair, _ := changes["starter.pair"].(string)
	tf, _ := changes["starter.timeframe"].(string)
	if tf == "" {
		tf = "5m"
	}
	if strategy == "" {
		invalid["starter.strategy"] = "required"
	}
	if !starterPair.MatchString(pair) {
		invalid["starter.pair"] = "invalid"
	}
	if seconds, err := banutils.TFToSecSafe(tf); err != nil || seconds <= 0 {
		invalid["starter.timeframe"] = "invalid"
	}
	// the starter wallet is funded in the base currency
	currency := d.expanded("base_currency")
	if currency == "" {
		invalid["base_currency"] = "required"
	}
	balance, _ := changes["starter.balance"].(float64)
	createWallet := len(fields) == 4
	if createWallet && balance <= 0 {
		invalid["starter.balance"] = "required"
	}
	if _, source := d.lookup("run_policy"); strings.HasPrefix(source, "--") {
		invalid["starter.strategy"] = "conflict"
	}
	if _, source := d.lookup("wallet_amounts"); createWallet && strings.HasPrefix(source, "--") {
		invalid["starter.balance"] = "conflict"
	}
	if len(invalid) != 0 {
		return used
	}
	policies := []map[string]any{{
		"engine": config.EngineTimeSeries, "name": strategy, "pairs": []string{pair}, "run_timeframes": []string{tf},
	}}
	if err := setup.SetValue(d.local.root, []string{"run_policy"}, policies); err != nil {
		invalid["starter.strategy"] = "invalid"
	}
	if createWallet {
		if err := setup.SetValue(d.local.root, []string{"wallet_amounts"}, map[string]float64{currency: balance}); err != nil {
			invalid["starter.balance"] = "invalid"
		}
	}
	return used
}
