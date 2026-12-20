package config

import (
	"strings"
	"testing"
)

// bt_compat: v0.9 reproduces the v0.9.7 backtest: v0.9.7 already ran the neutral hash bar order, the fresh equity
// curve, symmetric approximate funding and its default intra-bar path (all verified against a v0.9.7 rerun), so the
// preset adds exactly one difference of the current engine: unrounded exit prices. The other bt_legacy_* keys
// restore behaviours older than v0.9.7 and stay individually opt-in.
func TestBtCompatPresetAccessors(t *testing.T) {
	off := &Config{}
	if off.LegacyIntrabar() || off.LegacyExitPrice() || off.LegacyOrderMetrics() || off.LegacyApproxFunding() || off.BarOrderSymbol() || !off.FreshEquity() {
		t.Fatal("no compat key must leave the current engine")
	}
	var nilCfg *Config
	if nilCfg.LegacyIntrabar() || nilCfg.LegacyExitPrice() || nilCfg.BarOrderSymbol() || !nilCfg.FreshEquity() {
		t.Fatal("nil config must be the current engine")
	}
	preset := &Config{BTCompat: BtCompatV09}
	if !preset.LegacyExitPrice() {
		t.Fatal("bt_compat v0.9 must book exits at the unrounded fill price")
	}
	if !preset.LegacyEquitySampling() || (&Config{}).LegacyEquitySampling() || !(&Config{BTLegacyEquitySampling: true}).LegacyEquitySampling() {
		t.Fatal("bt_compat v0.9 (and the flat key) must keep the v0.9.x equity sampling; the default samples at the bar time's end")
	}
	if preset.LegacyIntrabar() || preset.LegacyOrderMetrics() || preset.LegacyApproxFunding() || preset.BarOrderSymbol() || !preset.FreshEquity() {
		t.Fatal("bt_compat v0.9 must not switch on behaviours that v0.9.x did not have by default")
	}
	yes, no := true, false
	if explicit := (&Config{BTCompat: BtCompatV09, BTFreshEquity: &yes}); !explicit.FreshEquity() {
		t.Fatal("bt_fresh_equity true stays on under the preset")
	}
	if explicit := (&Config{BTFreshEquity: &no}); explicit.FreshEquity() {
		t.Fatal("bt_fresh_equity false alone restores the cached curve")
	}
	flat := &Config{BTLegacyIntrabar: true, BTLegacyExitPrice: true, BTLegacyOrderMetrics: true, BTLegacyApproxFunding: true, BTBarOrder: BtBarOrderSymbol, BTFreshEquity: &no}
	if !flat.LegacyIntrabar() || !flat.LegacyExitPrice() || !flat.LegacyOrderMetrics() || !flat.LegacyApproxFunding() || !flat.BarOrderSymbol() || flat.FreshEquity() {
		t.Fatal("the flat keys must keep working")
	}
}

// Stored snapshots of every era keep parsing: flat bt_legacy_* keys, bt_compat. The no-op wallet key of old
// templates is no configuration key any more: the lenient stored parse warns about it and keeps going.
func TestBtCompatKeysParseFromSnapshot(t *testing.T) {
	doc := `
time_start: "2024-01-01"
time_end: "2024-02-01"
bt_legacy_intrabar: true
bt_legacy_order_metrics: true
bt_legacy_wallet_price: true
bt_legacy_approx_funding: true
bt_legacy_exit_price: true
bt_fresh_equity: false
bt_bar_order_seed: 3
bt_compat: v0.9
bt_bar_order: symbol
`
	spec, warnings, err := ParseStored([]byte(doc), "old.yml", EnvExpandAll())
	if err != nil {
		t.Fatal(err)
	}
	if len(warnings) != 1 || !strings.Contains(warnings[0], "bt_legacy_wallet_price") {
		t.Fatalf("want one unknown-key warning for bt_legacy_wallet_price, got %v", warnings)
	}
	cfg := spec.View()
	if !cfg.BTLegacyIntrabar || !cfg.BTLegacyExitPrice || cfg.BTBarOrderSeed != 3 || cfg.BTCompat != BtCompatV09 || !cfg.BarOrderSymbol() || cfg.FreshEquity() {
		t.Fatalf("snapshot keys lost: %+v", cfg)
	}
}
