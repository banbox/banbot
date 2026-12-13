package config

import "testing"

// The bt_compat: v0.9 preset equals setting every old-engine switch by hand; an explicit single key wins.
func TestBtCompatPresetAccessors(t *testing.T) {
	off := &Config{}
	if off.LegacyIntrabar() || off.LegacyOrderMetrics() || off.LegacyApproxFunding() || off.BarOrderSymbol() || !off.FreshEquity() {
		t.Fatal("no compat key must leave the current engine")
	}
	var nilCfg *Config
	if nilCfg.LegacyIntrabar() || nilCfg.BarOrderSymbol() || !nilCfg.FreshEquity() {
		t.Fatal("nil config must be the current engine")
	}
	preset := &Config{BTCompat: BtCompatV09}
	if !preset.LegacyIntrabar() || !preset.LegacyOrderMetrics() || !preset.LegacyApproxFunding() || !preset.BarOrderSymbol() || preset.FreshEquity() {
		t.Fatal("bt_compat v0.9 must switch every old-engine behaviour on")
	}
	yes, no := true, false
	over := &Config{BTCompat: BtCompatV09, BTBarOrder: BtBarOrderHash, BTFreshEquity: &yes}
	if over.BarOrderSymbol() || !over.FreshEquity() {
		t.Fatal("explicit bt_bar_order / bt_fresh_equity must win over the preset")
	}
	if explicit := (&Config{BTFreshEquity: &no}); explicit.FreshEquity() {
		t.Fatal("bt_fresh_equity false alone restores the cached curve")
	}
	flat := &Config{BTLegacyIntrabar: true, BTLegacyOrderMetrics: true, BTLegacyApproxFunding: true, BTBarOrder: BtBarOrderSymbol, BTFreshEquity: &no}
	if !flat.LegacyIntrabar() || !flat.LegacyOrderMetrics() || !flat.LegacyApproxFunding() || !flat.BarOrderSymbol() || flat.FreshEquity() {
		t.Fatal("the flat keys must keep working")
	}
}

// Stored snapshots of every era keep parsing: flat bt_legacy_* keys (including the no-op wallet key), bt_compat.
func TestBtCompatKeysParseFromSnapshot(t *testing.T) {
	doc := `
time_start: "2024-01-01"
time_end: "2024-02-01"
bt_legacy_intrabar: true
bt_legacy_order_metrics: true
bt_legacy_wallet_price: true
bt_legacy_approx_funding: true
bt_fresh_equity: false
bt_bar_order_seed: 3
bt_compat: v0.9
bt_bar_order: symbol
`
	spec, _, err := ParseStored([]byte(doc), "old.yml")
	if err != nil {
		t.Fatal(err)
	}
	cfg := spec.View()
	if !cfg.BTLegacyIntrabar || !cfg.BTLegacyWallet || cfg.BTBarOrderSeed != 3 || cfg.BTCompat != BtCompatV09 || !cfg.BarOrderSymbol() || cfg.FreshEquity() {
		t.Fatalf("snapshot keys lost: %+v", cfg)
	}
}
