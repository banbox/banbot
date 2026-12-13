package trader

import (
	"archive/zip"
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/tools/dataio"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

func TestKlineConsistencyRegistersDumpTypesOnlyOnce(t *testing.T) {
	path := t.TempDir() + "/empty.gob"
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	deps := dataio.KlineConsistencyDeps{Queries: storage.NewWithStorage(nil, storage.NewStorage(nil, false, "test:biz-tools")), Symbols: catalog.NewCatalog(), Logger: zap.NewNop()}
	for i := 0; i < 2; i++ {
		if err := dataio.TestKLineConsistency(path, deps); err != nil {
			t.Fatalf("run %d: %v", i, err)
		}
	}
	if err := os.WriteFile(path, []byte("not a gob stream"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := dataio.TestKLineConsistency(path, deps); err == nil {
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
				return dataio.ExportKlines(dataio.ExportOptions{Out: t.TempDir()}, nil, nil)
			},
		},
		{
			name: "purge",
			run: func() *errs.Error {
				return dataio.PurgeKlines(dataio.PurgeOptions{}, nil)
			},
		},
		{
			name: "adj-export",
			run: func() *errs.Error {
				return dataio.ExportAdjFactors(dataio.AdjExportOptions{Out: t.TempDir(), Pairs: []string{"BTC/USDT"}}, &dataio.KlineMaintenanceDeps{Context: context.Background()})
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

func TestRunHistSeriesRequiresOwnedDependencies(t *testing.T) {
	err := dataio.RunHistSeries(&dataio.RunHistSeriesArgs{OnData: func(*orm.DataSeries, []*orm.DataSeries) {}}, &biz.RuntimeDeps{
		Env: &rtenv.Env{},
	})
	if err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("error = %v, want ErrBadConfig", err)
	}
	for _, field := range []string{"core", "clock", "config", "market", "symbols", "storage", "strategies", "markets"} {
		if !strings.Contains(err.Error(), field) {
			t.Fatalf("error %q does not name missing %s dependency", err, field)
		}
	}
}

func TestNewExgOrderSetWithRuntimeDepsUsesOwnedState(t *testing.T) {
	dir := t.TempDir()
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.EnvProd)), Config: config.NewSpecWithDirs(&config.Config{}, dir, ""), Markets: marketsTyped(exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "owned", MarketType: banexg.MarketSpot}}), banexg.MarketSpot, "owned")},

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"owned": {Venue: "owned", Prod: &config.ApiSecretConfig{APIKey: "abcdef"}}}),
	}
	set, err := dataio.NewExgOrderSet(deps, "owned", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if set.Exchange() != deps.Markets.First().Trade.Exchange() || set.Name != "owned" || set.Market != banexg.MarketSpot {
		t.Fatalf("set escaped runtime dependencies: %+v", set)
	}
	if !strings.HasPrefix(set.Path(), dir) {
		t.Fatalf("cache path %q is outside runtime data directory %q", set.Path(), dir)
	}
}

func exgOrderSetDepsForTest(t *testing.T, accounts map[string]*config.AccountConfig) *biz.RuntimeDeps {
	t.Helper()
	return &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.EnvProd)), Config: config.NewSpecWithDirs(&config.Config{}, t.TempDir(), ""), Markets: marketsTyped(exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketSpot}}), banexg.MarketSpot, slices.Collect(maps.Keys(accounts))...)},

		Accounts: rtenv.NewAccountBook(accounts),
	}
}

func TestNewExgOrderSetWithRuntimeDepsRejectsMissingAccount(t *testing.T) {
	deps := exgOrderSetDepsForTest(t, map[string]*config.AccountConfig{})
	if _, err := dataio.NewExgOrderSet(deps, "missing", "binance", banexg.MarketSpot); err == nil {
		t.Fatal("missing runtime account was accepted")
	}
}

func TestNewExgOrderSetWithRuntimeDepsRejectsUnsafeCacheIdentity(t *testing.T) {
	deps := exgOrderSetDepsForTest(t, map[string]*config.AccountConfig{"../escape": {
		Venue: "binance", Prod: &config.ApiSecretConfig{APIKey: "abcdef"},
	}})
	if _, err := dataio.NewExgOrderSet(deps, "../escape", "binance", banexg.MarketSpot); err == nil {
		t.Fatal("unsafe order-cache account was accepted")
	}
}

func TestNewExgOrderSetWithRuntimeDepsRejectsWrongExchangeIdentity(t *testing.T) {
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.EnvProd)), Config: config.NewSpecWithDirs(&config.Config{}, t.TempDir(), ""), Markets: marketsTyped(exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "primary", MarketType: banexg.MarketSpot}}), banexg.MarketSpot, "owned")},

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"owned": {Venue: "other", Prod: &config.ApiSecretConfig{APIKey: "abcdef"}}}),
	}
	if _, err := dataio.NewExgOrderSet(deps, "owned", "other", banexg.MarketSpot); err == nil || err.Code != core.ErrBadConfig {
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
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.EnvProd)), Config: config.NewSpecWithDirs(&config.Config{}, dir, ""), Markets: marketsTyped(exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "owned", MarketType: banexg.MarketSpot}}), banexg.MarketSpot, "owned")},

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"owned": {Venue: "owned", Prod: &config.ApiSecretConfig{APIKey: "abcdef"}}}),
	}
	if _, err := dataio.NewExgOrderSet(deps, "owned", "", ""); err == nil || err.Code != errs.CodeIOReadFail {
		t.Fatalf("corrupt cache error = %v, want read failure", err)
	}
}

func TestPurgeKlinesWithRuntimeDepsDeclinesBeforeQuery(t *testing.T) {
	exchange := exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "owned-exchange", MarketType: banexg.MarketSpot}})
	symbols := catalog.NewCatalog()
	if err := symbols.SetInstruments([]*orm.Instrument{{ID: 1, Scope: "owned-exchange", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}}); err != nil {
		t.Fatal(err)
	}
	var prompt []string
	err := dataio.PurgeKlines(dataio.PurgeOptions{Pairs: []string{"BTC/USDT"}, TimeFrames: []string{"1m"}}, &dataio.KlineMaintenanceDeps{
		Context: context.Background(), Queries: storage.NewWithStorage(nil, storage.NewStorage(nil, false, "test:biz-tools")), Symbols: symbols,
		Config:  &config.Config{Markets: config.SingleMarket("crypto", "owned-exchange", banexg.MarketSpot)},
		Markets: exgmarket.MarketsOf(exchange), Logger: zap.NewNop(), Location: time.UTC,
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
		return exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: id, MarketType: marketType}})
	}
	deps := &dataio.KlineLoadRuntimeDeps{
		Queries: &storage.Queries{}, Symbols: catalog.NewCatalog(),
		Markets: exgmarket.MarketsOf(venue("alpha", banexg.MarketSpot), venue("beta", banexg.MarketLinear)),
	}
	err := dataio.LoadZipFile("2024.zip", 0, &zip.File{}, deps)
	if err == nil || err.Code != errs.CodeNotSupport || !strings.Contains(err.Short(), "alpha_spot, beta_linear") || !strings.Contains(err.Short(), "--market") {
		t.Fatalf("several markets without a selected market = %v", err)
	}
}

func TestKlineToolsWorkOnTheSelectedMarketOnly(t *testing.T) {
	venue := func(id string) banexg.BanExchange {
		return exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: id, MarketType: banexg.MarketSpot}})
	}
	markets := exgmarket.MarketsOf(venue("alpha"), venue("beta"))
	symbols := catalog.NewCatalog()
	if err := symbols.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "alpha", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 2, Scope: "beta", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 3, Scope: "beta", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	deps := func(market *exgmarket.MarketCtx, prompt *[]string) *dataio.KlineMaintenanceDeps {
		return &dataio.KlineMaintenanceDeps{
			Context: context.Background(), Queries: storage.NewWithStorage(nil, storage.NewStorage(nil, false, "test:biz-tools")), Symbols: symbols, Config: &config.Config{},
			Markets: markets, Market: market, Logger: zap.NewNop(), Location: time.UTC,
			Confirm: func(lines []string, _, _ string, _ bool) bool {
				*prompt = append([]string(nil), lines...)
				return false
			},
		}
	}
	var prompt []string
	// several markets and none selected: the typed error, nothing asked
	err := dataio.PurgeKlines(dataio.PurgeOptions{TimeFrames: []string{"1m"}}, deps(nil, &prompt))
	if err == nil || err.Code != errs.CodeNotSupport || !strings.Contains(err.Short(), "alpha_spot, beta_spot") || len(prompt) > 0 {
		t.Fatalf("purge without a market = %v (prompt %v)", err, prompt)
	}
	// the selected market lists its own instruments: beta has two, alpha one, the shared symbol is not mixed
	for label, want := range map[string][]string{"beta_spot": {"BTC/USDT", "ETH/USDT"}, "alpha_spot": {"BTC/USDT"}} {
		prompt = nil
		if err := dataio.PurgeKlines(dataio.PurgeOptions{TimeFrames: []string{"1m"}}, deps(markets.Get(label), &prompt)); err != nil {
			t.Fatal(err)
		}
		got := strings.Join(prompt, "\n")
		if !strings.Contains(got, fmt.Sprintf("symbols(%d)", len(want))) || !strings.Contains(got, label) {
			t.Fatalf("market %s purge prompt = %q, want %d symbols", label, got, len(want))
		}
	}
	// a symbol of the other market only is refused, not found through it
	prompt = nil
	err = dataio.PurgeKlines(dataio.PurgeOptions{Pairs: []string{"ETH/USDT"}, TimeFrames: []string{"1m"}}, deps(markets.Get("alpha_spot"), &prompt))
	if err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("symbol of another market = %v, want an invalid-symbol error", err)
	}
	// a market that is not of the runtime
	other := exgmarket.MarketsOf(venue("gamma")).First()
	if _, err := dataio.ScopeMarkets(markets, other, "x"); err == nil || err.Code != errs.CodeParamInvalid {
		t.Fatalf("foreign market = %v", err)
	}
}
