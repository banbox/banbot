package config

import (
	"os"
	"strings"
	"testing"
)

// config.as_run.yml of a banbot v0.9.7 factor run (testdata/v0.9.7_factor.yml; the notification, API server and
// webhook sections of the original were dropped). It must parse leniently with the single-venue `exchange` block
// reported as a warning, and keep every readable value.
func TestParseStoredV097Snapshot(t *testing.T) {
	data, err := os.ReadFile("testdata/v0.9.7_factor.yml")
	if err != nil {
		t.Fatal(err)
	}
	spec, warnings, perr := ParseStored(data, "config.as_run.yml", EnvExpandAll())
	if perr != nil {
		t.Fatal(perr)
	}
	if !strings.Contains(strings.Join(warnings, "\n"), "`exchange` is no longer a configuration key") {
		t.Fatalf("warnings: %v", warnings)
	}
	cfg := spec.View()
	if cfg.Leverage != 2 || cfg.StakeAmount != 1000 || cfg.WalletAmounts["USDT"] != 10000 || !cfg.BTNoKlineDownload ||
		cfg.BTNetCost != 15 || len(cfg.Pairs) != 5 || cfg.Pairs[0] != "BTC" || len(cfg.Policies) != 1 {
		t.Fatalf("readable values lost: leverage=%v stake=%v wallet=%v pairs=%v policies=%d", cfg.Leverage, cfg.StakeAmount, cfg.WalletAmounts, cfg.Pairs, len(cfg.Policies))
	}
	pol := cfg.Policies[0]
	if pol.Name != "demo" || pol.Engine != "factor" || pol.StrategyID != "s1" {
		t.Fatalf("run_policy: %+v", pol)
	}
	// the old file predates the compat group: nothing switches an old-engine behaviour on
	if cfg.LegacyIntrabar() || cfg.LegacyApproxFunding() || cfg.BarOrderSymbol() || !cfg.FreshEquity() {
		t.Fatal("a stored v0.9.7 config must not enable compat switches by itself")
	}
}

// The v0.5.7 template (removed single-venue keys) is refused by a strict load but a stored snapshot of that era
// still reads, with the removed keys reported as warnings.
func TestParseStoredV057Template(t *testing.T) {
	data, err := os.ReadFile("testdata/v0.5.7.yml")
	if err != nil {
		t.Fatal(err)
	}
	spec, warnings, perr := ParseStored(data, "v0.5.7.yml", EnvExpandAll())
	if perr != nil {
		t.Fatal(perr)
	}
	if spec.View() == nil || len(warnings) == 0 {
		t.Fatalf("view=%v warnings=%v", spec.View(), warnings)
	}
}
