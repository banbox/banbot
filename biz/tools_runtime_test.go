package biz

import (
	"archive/zip"
	"context"
	"github.com/banbox/banbot/exg"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

func TestKlineConsistencyRegistersDumpTypesOnlyOnce(t *testing.T) {
	path := t.TempDir() + "/empty.gob"
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	deps := KlineConsistencyDeps{Queries: orm.New(nil), Symbols: orm.NewCatalog(), Logger: zap.NewNop()}
	for i := 0; i < 2; i++ {
		if err := TestKLineConsistencyWithRuntimeDeps(path, deps); err != nil {
			t.Fatalf("run %d: %v", i, err)
		}
	}
	if err := os.WriteFile(path, []byte("not a gob stream"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := TestKLineConsistencyWithRuntimeDeps(path, deps); err == nil {
		t.Fatal("invalid dump unexpectedly succeeded")
	}
}

func TestKlineMaintenanceRuntimeDepsAreRequired(t *testing.T) {
	for _, test := range []struct {
		name string
		run  func() *errs.Error
	}{
		{
			name: "export",
			run: func() *errs.Error {
				return ExportKlinesWithRuntimeDeps(&config.CmdArgs{OutPath: t.TempDir()}, nil, nil)
			},
		},
		{
			name: "purge",
			run: func() *errs.Error {
				return PurgeKlinesWithRuntimeDeps(&config.CmdArgs{}, nil)
			},
		},
		{
			name: "adj-export",
			run: func() *errs.Error {
				return ExportAdjFactorsWithRuntimeDeps(&config.CmdArgs{OutPath: t.TempDir(), Pairs: []string{"BTC/USDT"}}, &KlineMaintenanceDeps{Context: context.Background()})
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := test.run()
			if err == nil || err.Code != core.ErrBadConfig {
				t.Fatalf("error = %v, want ErrBadConfig", err)
			}
		})
	}
}

func TestRunHistSeriesWithRuntimeDepsRequiresOwnedDependencies(t *testing.T) {
	err := RunHistSeriesWithRuntimeDeps(&RunHistSeriesArgs{OnData: func(*orm.DataSeries, []*orm.DataSeries) {}}, RuntimeDeps{})
	if err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("error = %v, want ErrBadConfig", err)
	}
	for _, field := range []string{"core", "clock", "config", "market", "symbols", "storage", "strategies", "markets"} {
		if !strings.Contains(err.Error(), field) {
			t.Fatalf("error %q does not name missing %s dependency", err, field)
		}
	}
}

func TestRunHistSeriesRejectsMissingCallback(t *testing.T) {
	err := RunHistSeries(&RunHistSeriesArgs{})
	if err == nil || err.Code != errs.CodeParamRequired {
		t.Fatalf("error = %v, want parameter error", err)
	}
}

func TestNewExgOrderSetWithRuntimeDepsUsesOwnedState(t *testing.T) {
	dir := t.TempDir()
	deps := RuntimeDeps{
		Core:     &core.State{RunEnv: core.RunEnvProd},
		Config:   config.NewSnapshotWithDirs(&config.Config{}, dir, ""),
		Accounts: map[string]*config.AccountConfig{"owned": {Venue: "owned", Prod: &config.ApiSecretConfig{APIKey: "abcdef"}}},
		Markets:  marketsTyped(exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "owned", MarketType: banexg.MarketSpot}}), banexg.MarketSpot, "owned"),
	}
	set, err := NewExgOrderSetWithRuntimeDeps(deps, "owned", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if set.exchange != deps.Markets.First().Trade.Exchange() || set.Name != "owned" || set.Market != banexg.MarketSpot {
		t.Fatalf("set escaped runtime dependencies: %+v", set)
	}
	if !strings.HasPrefix(set.path, dir) {
		t.Fatalf("cache path %q is outside runtime data directory %q", set.path, dir)
	}
}

func exgOrderSetDepsForTest(t *testing.T, accounts map[string]*config.AccountConfig) RuntimeDeps {
	t.Helper()
	return RuntimeDeps{
		Core:     &core.State{RunEnv: core.RunEnvProd},
		Config:   config.NewSnapshotWithDirs(&config.Config{}, t.TempDir(), ""),
		Accounts: accounts,
		Markets:  marketsTyped(exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketSpot}}), banexg.MarketSpot, slices.Collect(maps.Keys(accounts))...),
	}
}

func TestNewExgOrderSetWithRuntimeDepsRejectsMissingAccount(t *testing.T) {
	deps := exgOrderSetDepsForTest(t, map[string]*config.AccountConfig{})
	if _, err := NewExgOrderSetWithRuntimeDeps(deps, "missing", "binance", banexg.MarketSpot); err == nil {
		t.Fatal("missing runtime account was accepted")
	}
}

func TestNewExgOrderSetWithRuntimeDepsRejectsUnsafeCacheIdentity(t *testing.T) {
	deps := exgOrderSetDepsForTest(t, map[string]*config.AccountConfig{"../escape": {
		Venue: "binance", Prod: &config.ApiSecretConfig{APIKey: "abcdef"},
	}})
	if _, err := NewExgOrderSetWithRuntimeDeps(deps, "../escape", "binance", banexg.MarketSpot); err == nil {
		t.Fatal("unsafe order-cache account was accepted")
	}
}

func TestNewExgOrderSetWithRuntimeDepsRejectsWrongExchangeIdentity(t *testing.T) {
	deps := RuntimeDeps{
		Core:     &core.State{RunEnv: core.RunEnvProd},
		Config:   config.NewSnapshotWithDirs(&config.Config{}, t.TempDir(), ""),
		Accounts: map[string]*config.AccountConfig{"owned": {Venue: "other", Prod: &config.ApiSecretConfig{APIKey: "abcdef"}}},
		Markets:  marketsTyped(exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "primary", MarketType: banexg.MarketSpot}}), banexg.MarketSpot, "owned"),
	}
	if _, err := NewExgOrderSetWithRuntimeDeps(deps, "owned", "other", banexg.MarketSpot); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("wrong exchange identity error = %v, want bad config", err)
	}
}

func TestNewExgOrderSetWithRuntimeDepsRejectsCorruptCache(t *testing.T) {
	dir := t.TempDir()
	cacheDir := filepath.Join(dir, "exgOrders")
	if err := os.MkdirAll(cacheDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cacheDir, "owned_spot_owned_abcde.gob"), []byte("not a gob"), 0644); err != nil {
		t.Fatal(err)
	}
	deps := RuntimeDeps{
		Core:     &core.State{RunEnv: core.RunEnvProd},
		Config:   config.NewSnapshotWithDirs(&config.Config{}, dir, ""),
		Accounts: map[string]*config.AccountConfig{"owned": {Venue: "owned", Prod: &config.ApiSecretConfig{APIKey: "abcdef"}}},
		Markets:  marketsTyped(exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "owned", MarketType: banexg.MarketSpot}}), banexg.MarketSpot, "owned"),
	}
	if _, err := NewExgOrderSetWithRuntimeDeps(deps, "owned", "", ""); err == nil || err.Code != errs.CodeIOReadFail {
		t.Fatalf("corrupt cache error = %v, want read failure", err)
	}
}

func TestPurgeKlinesWithRuntimeDepsDeclinesBeforeQuery(t *testing.T) {
	exchange := exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "owned-exchange", MarketType: banexg.MarketSpot}})
	symbols := orm.NewCatalog()
	if err := symbols.SetInstruments([]*orm.Instrument{{ID: 1, Scope: "owned-exchange", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}}); err != nil {
		t.Fatal(err)
	}
	var prompt []string
	err := PurgeKlinesWithRuntimeDeps(&config.CmdArgs{Pairs: []string{"BTC/USDT"}, TimeFrames: []string{"1m"}}, &KlineMaintenanceDeps{
		Context: context.Background(), Queries: orm.New(nil), Symbols: symbols,
		Config:  &config.Config{Markets: config.SingleMarket("crypto", "owned-exchange", banexg.MarketSpot)},
		Markets: exg.MarketsOf(exchange), Logger: zap.NewNop(), Location: time.UTC,
		Confirm: func(lines []string, _, _ string, _ bool) bool { prompt = append([]string(nil), lines...); return false },
	})
	if err != nil {
		t.Fatalf("declined purge returned error: %v", err)
	}
	got := strings.Join(prompt, "\n")
	for _, want := range []string{"owned-exchange", "BTC/USDT", "1m"} {
		if !strings.Contains(got, want) {
			t.Fatalf("confirmation = %q, want %q", got, want)
		}
	}
}

func TestLoadZipSeriesNeedsOneMarketWhenSeveralAreConfigured(t *testing.T) {
	venue := func(id, marketType string) banexg.BanExchange {
		return exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: id, MarketType: marketType}})
	}
	deps := &KlineLoadRuntimeDeps{
		Queries: &orm.Queries{}, Symbols: orm.NewCatalog(),
		Markets: exg.MarketsOf(venue("alpha", banexg.MarketSpot), venue("beta", banexg.MarketLinear)),
	}
	err := loadZipSeriesWithRuntimeDeps("2024.zip", 0, &zip.File{}, deps)
	if err == nil || err.Code != errs.CodeNotSupport || !strings.Contains(err.Short(), "alpha_spot, beta_linear") || !strings.Contains(err.Short(), "--market") {
		t.Fatalf("several markets without a selected market = %v", err)
	}
}
