package entry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type explicitExchangeStub struct {
	banexg.Venue
	info           *banexg.ExgInfo
	base           *banexg.Exchange
	contract       bool
	loadCalls      int
	initCalls      int
	bracketLoads   int
	loadBracketErr *errs.Error
	netDisable     bool
}

func (e *explicitExchangeStub) Info() *banexg.ExgInfo { return e.info }

// GetExg exposes the market catalog the way a banexg adapter does.
func (e *explicitExchangeStub) GetExg() *banexg.Exchange {
	if e.base == nil {
		e.base = &banexg.Exchange{ExgInfo: e.info}
	}
	return e.base
}

func (e *explicitExchangeStub) IsContract(string) bool { return e.contract }

func (e *explicitExchangeStub) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	e.loadCalls++
	return banexg.MarketMap{}, nil
}

func (e *explicitExchangeStub) InitLeverageBrackets() *errs.Error {
	e.initCalls++
	return nil
}

func (e *explicitExchangeStub) LoadLeverageBrackets(bool, map[string]interface{}) *errs.Error {
	e.bracketLoads++
	return e.loadBracketErr
}

func (e *explicitExchangeStub) GetNetDisable() bool { return e.netDisable }

func (e *explicitExchangeStub) SetNetDisable(v bool) { e.netDisable = v }

func (e *explicitExchangeStub) GetCurMarkets() banexg.MarketMap { return e.GetExg().Markets }

func (e *explicitExchangeStub) Close() *errs.Error { return nil }

// initializeExplicitExchange runs the entry start-up of a runtime over one venue session the way every entry
// path does: composeRuntime with the venue's markets, then syncRuntime (Runtime.SyncMarkets and the contract
// margin rules).
func initializeExplicitExchange(t *testing.T, exchange *explicitExchangeStub, snapshot *config.Spec, netDisabled bool, mode string, logger *zap.Logger) *errs.Error {
	t.Helper()
	if exchange.info.ID == "" {
		exchange.info.ID = "binance"
	}
	exchange.netDisable = netDisabled
	if snapshot == nil {
		snapshot = config.NewSpecWithDirs(&config.Config{}, t.TempDir(), "")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &explicitEntrySession{process: runtime.NewProcess(), ctx: ctx, netDisable: netDisabled, logger: logger}
	defer session.close()
	rt, err := session.composeRuntime(ctx, snapshot, mode, 0, exgmarket.MarketsOf(exchange))
	if err != nil {
		return err
	}
	defer func() { rt.Close(); rt.Join() }()
	return session.syncRuntime(ctx, rt)
}

func TestInitializeExplicitExchangeInitializesContractBrackets(t *testing.T) {
	contract := &explicitExchangeStub{info: &banexg.ExgInfo{MarketType: banexg.MarketLinear}, contract: true}
	if err := initializeExplicitExchange(t, contract, nil, true, core.RunModeBackTest, nil); err != nil {
		t.Fatal(err)
	}
	if contract.loadCalls != 1 || contract.bracketLoads != 0 || contract.initCalls != 1 {
		t.Fatalf("offline contract calls markets=%d brackets=%d init=%d", contract.loadCalls, contract.bracketLoads, contract.initCalls)
	}

	spot := &explicitExchangeStub{info: &banexg.ExgInfo{MarketType: banexg.MarketSpot}}
	if err := initializeExplicitExchange(t, spot, nil, true, core.RunModeBackTest, nil); err != nil {
		t.Fatal(err)
	}
	if spot.loadCalls != 1 || spot.initCalls != 0 {
		t.Fatalf("spot calls load=%d init=%d", spot.loadCalls, spot.initCalls)
	}

	online := &explicitExchangeStub{info: &banexg.ExgInfo{MarketType: banexg.MarketLinear}, contract: true}
	if err := initializeExplicitExchange(t, online, nil, false, core.RunModeLive, nil); err != nil {
		t.Fatal(err)
	}
	if online.loadCalls != 1 || online.bracketLoads != 1 || online.initCalls != 0 {
		t.Fatalf("online contract calls markets=%d brackets=%d init=%d", online.loadCalls, online.bracketLoads, online.initCalls)
	}
}

// A (venue id, market type) identity is served by the configured market of that venue and type; another type
// of a configured venue derives a market from it (same rule profile); a venue no market uses cannot be derived.
func TestIdentityConfigSelectsOrDerivesOneMarket(t *testing.T) {
	cfg := &config.Config{Markets: map[string]*config.MarketConfig{
		"crypto":   {Venue: "binance", Type: banexg.MarketLinear, Kind: []string{"future"}, Quote: []string{"USDT"}},
		"us_stock": {Data: "eodhd"},
	}, BaseCurrency: "USDT", Accounts: map[string]*config.AccountConfig{"main": {Venue: "binance"}},
		Policies: []*config.RunPolicyConfig{{Name: "demo", Markets: []string{"us_stock", "crypto"}}}}
	if err := cfg.NormalizeMarkets(); err != nil {
		t.Fatal(err)
	}
	same, err := identityConfig(cfg, "binance", banexg.MarketLinear)
	if err != nil {
		t.Fatal(err)
	}
	if len(same.Markets) != 1 || same.Markets["crypto"] == nil || same.Markets["crypto"].Type != banexg.MarketLinear || !slices.Equal(same.Markets["crypto"].Kind, []string{"future"}) {
		t.Fatalf("configured identity = %#v", same.Markets)
	}
	if !slices.Equal(same.Policies[0].Markets, []string{"crypto"}) || same.Accounts["main"] == nil {
		t.Fatalf("configured identity kept policy markets %v accounts %v", same.Policies[0].Markets, same.Accounts)
	}
	spot, err := identityConfig(cfg, "binance", banexg.MarketSpot)
	if err != nil {
		t.Fatal(err)
	}
	derived := spot.Markets["binance_spot"]
	if len(spot.Markets) != 1 || derived == nil || derived.Type != banexg.MarketSpot || derived.Profile != "crypto" || len(derived.Kind) != 0 || derived.TradeVenue() != "binance" {
		t.Fatalf("derived spot identity = %#v", spot.Markets)
	}
	stock, err := identityConfig(cfg, "eodhd", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(stock.Markets) != 1 || stock.Markets["us_stock"] == nil || stock.Accounts["main"] != nil {
		t.Fatalf("data-only identity = %#v accounts %v", stock.Markets, stock.Accounts)
	}
	if len(cfg.Markets) != 2 || cfg.Accounts["main"] == nil || len(cfg.Policies[0].Markets) != 2 {
		t.Fatal("identityConfig changed the parent configuration")
	}
	if _, err = identityConfig(cfg, "okx", banexg.MarketSpot); err == nil || !strings.Contains(err.Short(), "markets.okx_spot.profile is required") {
		t.Fatalf("underivable identity error = %v", err)
	}
}

func TestInitializeExplicitExchangeUsesSnapshotBracketsAndLogsFallback(t *testing.T) {
	snapshot := explicitMarketSnapshotFixture(t, false)
	configured := &explicitExchangeStub{info: &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}, contract: true}
	if err := initializeExplicitExchange(t, configured, snapshot, false, core.RunModeBackTest, nil); err != nil {
		t.Fatal(err)
	}
	if configured.bracketLoads != 0 || configured.initCalls != 1 {
		t.Fatalf("snapshot calls brackets=%d init=%d", configured.bracketLoads, configured.initCalls)
	}
	liveConfigured := &explicitExchangeStub{info: &banexg.ExgInfo{MarketType: banexg.MarketLinear}, contract: true}
	if err := initializeExplicitExchange(t, liveConfigured, snapshot, false, core.RunModeLive, nil); err != nil {
		t.Fatal(err)
	}
	if liveConfigured.bracketLoads != 1 || liveConfigured.initCalls != 0 {
		t.Fatalf("live snapshot calls brackets=%d init=%d", liveConfigured.bracketLoads, liveConfigured.initCalls)
	}

	// a live account whose own brackets cannot be loaded does not start on default tiers
	fallback := &explicitExchangeStub{info: &banexg.ExgInfo{MarketType: banexg.MarketLinear}, contract: true}
	fallback.loadBracketErr = errs.NewMsg(errs.CodeRunTime, "unavailable")
	err := initializeExplicitExchange(t, fallback, nil, false, core.RunModeLive, nil)
	if err == nil || !strings.Contains(err.Error(), "does not fall back to default tiers") {
		t.Fatalf("a live start with unloadable brackets: %v", err)
	}
	if fallback.bracketLoads != 1 || fallback.initCalls != 0 {
		t.Fatalf("fail-closed calls brackets=%d init=%d", fallback.bracketLoads, fallback.initCalls)
	}
	// a replay keeps the documented fallback: the defaults, with the deviation logged
	var output bytes.Buffer
	logger := zap.New(zapcore.NewCore(zapcore.NewConsoleEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(&output), zap.ErrorLevel))
	replay := &explicitExchangeStub{info: &banexg.ExgInfo{MarketType: banexg.MarketLinear}, contract: true}
	replay.loadBracketErr = errs.NewMsg(errs.CodeRunTime, "unavailable")
	if err := initializeExplicitExchange(t, replay, nil, false, core.RunModeBackTest, logger); err != nil {
		t.Fatal(err)
	}
	if replay.bracketLoads != 1 || replay.initCalls != 1 {
		t.Fatalf("fallback calls brackets=%d init=%d", replay.bracketLoads, replay.initCalls)
	}
	if !bytes.Contains(output.Bytes(), []byte("maint margin calculation may have large deviation")) {
		t.Fatalf("missing fallback warning: %s", output.String())
	}
}

func TestInitializeExplicitExchangeMissingCredsIsDebug(t *testing.T) {
	var output bytes.Buffer
	logger := zap.New(zapcore.NewCore(zapcore.NewConsoleEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(&output), zap.DebugLevel))
	stub := &explicitExchangeStub{info: &banexg.ExgInfo{MarketType: banexg.MarketLinear}, contract: true}
	stub.loadBracketErr = errs.NewMsg(errs.CodeCredsRequired, "credential required")
	if err := initializeExplicitExchange(t, stub, nil, false, core.RunModeBackTest, logger); err != nil {
		t.Fatal(err)
	}
	if stub.initCalls != 1 {
		t.Fatalf("default brackets not initialized, init=%d", stub.initCalls)
	}
	text := output.String()
	if !strings.Contains(text, "debug") || strings.Contains(text, "warn") || strings.Contains(text, "\terror\t") {
		t.Fatalf("missing creds should log at debug level only: %s", text)
	}
}

func explicitMarketSnapshotFixture(t *testing.T, invalidHash bool) *config.Spec {
	t.Helper()
	const symbol = "BTC/USDT:USDT"
	data, err := json.Marshal(map[string]any{
		"exchange": "binance", "market_type": banexg.MarketLinear,
		"markets": banexg.MarketMap{symbol: {
			ID: "BTCUSDT", Symbol: symbol, Linear: true, Contract: true,
			Precision: &banexg.Precision{Price: 2, Amount: 3},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "markets.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(data))
	if invalidHash {
		hash = strings.Repeat("0", 64)
	}
	return config.NewSpecWithDirs(&config.Config{
		Markets: config.SingleMarket("crypto", "binance", banexg.MarketLinear), BaseCurrency: "USDT",
		Venues: map[string]map[string]interface{}{
			"binance": {"market_snapshot": "@markets.json", "market_snapshot_sha256": hash},
		},
	}, root, "")
}

func TestInitializeExplicitExchangeOfflineSnapshotAvoidsMarketRequest(t *testing.T) {
	for _, mode := range []string{core.RunModeData, core.RunModeBackTest} {
		t.Run(mode, func(t *testing.T) {
			exchange := &explicitExchangeStub{info: &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}, contract: true}
			if err := initializeExplicitExchange(t, exchange, explicitMarketSnapshotFixture(t, false), true, mode, nil); err != nil {
				t.Fatal(err)
			}
			if exchange.loadCalls != 0 || exchange.bracketLoads != 0 || exchange.initCalls != 1 || exchange.GetExg().Markets["BTC/USDT:USDT"] == nil {
				t.Fatalf("snapshot initialization called exchange markets=%d brackets=%d init=%d; markets=%#v", exchange.loadCalls, exchange.bracketLoads, exchange.initCalls, exchange.GetExg().Markets)
			}
		})
	}
}

func TestInitializeExplicitExchangeRejectsInvalidSnapshotHash(t *testing.T) {
	exchange := &explicitExchangeStub{info: &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}, contract: true}
	err := initializeExplicitExchange(t, exchange, explicitMarketSnapshotFixture(t, true), true, core.RunModeData, nil)
	if err == nil || !strings.Contains(err.Error(), "market_snapshot_sha256 mismatch") {
		t.Fatalf("invalid snapshot hash error = %v", err)
	}
	if exchange.loadCalls != 0 || exchange.initCalls != 0 || exchange.bracketLoads != 0 {
		t.Fatal("invalid snapshot fell back to exchange initialization")
	}
}

func (e *explicitExchangeStub) AllMarkets() banexg.MarketMap { return e.GetExg().AllMarkets() }

func (e *explicitExchangeStub) CurrencyByCode(code string) *banexg.Currency {
	return e.GetExg().CurrencyByCode(code)
}
