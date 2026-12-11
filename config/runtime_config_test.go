package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/core"
)

func TestResolveDataDirIsExplicitAndDoesNotInstallGlobal(t *testing.T) {
	oldDir := DataDir
	oldEnv, hadEnv := os.LookupEnv("BanDataDir")
	t.Cleanup(func() {
		DataDir = oldDir
		if hadEnv {
			_ = os.Setenv("BanDataDir", oldEnv)
		} else {
			_ = os.Unsetenv("BanDataDir")
		}
	})
	DataDir = "legacy"
	_ = os.Setenv("BanDataDir", filepath.Join("relative", "data"))

	got := ResolveDataDir("./runtime-data")
	want, err := filepath.Abs("./runtime-data")
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("ResolveDataDir explicit = %q, want %q", got, want)
	}
	if DataDir != "legacy" {
		t.Fatalf("ResolveDataDir installed global DataDir %q", DataDir)
	}
}

func TestResolveDataDirUsesEnvironmentWhenExplicitIsEmpty(t *testing.T) {
	oldEnv, hadEnv := os.LookupEnv("BanDataDir")
	t.Cleanup(func() {
		if hadEnv {
			_ = os.Setenv("BanDataDir", oldEnv)
		} else {
			_ = os.Unsetenv("BanDataDir")
		}
	})
	_ = os.Setenv("BanDataDir", "./env-data")
	want, err := filepath.Abs("./env-data")
	if err != nil {
		t.Fatal(err)
	}
	if got := ResolveDataDir(""); got != want {
		t.Fatalf("ResolveDataDir environment = %q, want %q", got, want)
	}
}

func TestLoadRuntimeSnapshotDoesNotInstallGlobals(t *testing.T) {
	previousDir, previousMode := DataDir, core.RunMode
	args := &CmdArgs{DataDir: t.TempDir(), NoDefault: true, ConfigData: `
name: isolated
env: dry_run
markets:
  crypto: {venue: binance, type: linear, quote: USDT}
time_start: "2024-01-01"
time_end: "2024-01-02"
pairs: [BTC]
accounts:
  zeta: {}
`}
	snapshot, err := LoadRuntimeSnapshot(args)
	if err != nil {
		t.Fatal(err)
	}
	view := snapshot.View()
	// symbols are resolved at runtime through the catalog: config no longer rewrites them
	if view.Name != "isolated" || len(view.Pairs) != 1 || view.Pairs[0] != "BTC" || snapshot.DefaultAccount() != "default" {
		t.Fatalf("runtime configuration was not loaded: %#v", view)
	}
	market := view.Markets["crypto"]
	if market == nil || market.Profile != "crypto" || market.Type != "linear" || len(market.Quote) != 1 ||
		market.Quote[0] != "USDT" || view.BaseCurrency != "USDT" || view.Accounts["zeta"].Venue != "binance" ||
		view.LimitVolSecs != 10 || view.SpiderAddr != "127.0.0.1:6789" {
		t.Fatalf("runtime configuration was not normalized: %#v", view)
	}
	if DataDir != previousDir || core.RunMode != previousMode || args.Inited {
		t.Fatal("loading runtime configuration modified process or caller state")
	}
}
