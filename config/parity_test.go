package config

import (
	"slices"
	"testing"
)

func TestParityCurrencies(t *testing.T) {
	var nilCfg *Config
	if nilCfg.ParityCurrencies() != nil || (&Config{}).ParityCurrencies() != nil {
		t.Fatal("no base currency: nothing is par")
	}
	for _, tc := range []struct {
		name string
		cfg  Config
		want []string
	}{
		{"24x7 account: the base only", Config{BaseCurrency: "USDT"}, []string{"USDT"}},
		{"a stablecoin is par only when configured", Config{BaseCurrency: "USD", PeggedCurrencies: []string{"USDT", "USDC"}}, []string{"USD", "USDT", "USDC"}},
		{"A-share account", Config{BaseCurrency: "CNY"}, []string{"CNY"}},
	} {
		if got := tc.cfg.ParityCurrencies(); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
	c := Config{BaseCurrency: "usdt", PeggedCurrencies: []string{" usdc ", "USDT", "usdc", ""}}
	snap := c.Clone()
	if !slices.Equal(snap.PeggedCurrencies, c.PeggedCurrencies) {
		t.Errorf("snapshot copy dropped pegged currencies: %v", snap.PeggedCurrencies)
	}
}
