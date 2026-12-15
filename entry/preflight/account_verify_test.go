package preflight

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type accessExchange struct {
	banexg.Venue
	access *banexg.AccountAccess
}

func (e accessExchange) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	return nil, nil
}

func (e accessExchange) FetchBalance(map[string]interface{}) (*banexg.Balances, *errs.Error) {
	return &banexg.Balances{}, nil
}

func (e accessExchange) FetchAccountAccess(map[string]interface{}) (*banexg.AccountAccess, *errs.Error) {
	return e.access, nil
}

// A linear market is margin-aware: the check reads the margin mode from the account's positions.
func (e accessExchange) FetchAccountPositions([]string, map[string]interface{}) ([]*banexg.Position, *errs.Error) {
	return nil, nil
}

func (e accessExchange) FetchPositions([]string, map[string]interface{}) ([]*banexg.Position, *errs.Error) {
	return nil, nil
}

func verifyDeps(access *banexg.AccountAccess, cfg *config.AccountConfig) *biz.RuntimeDeps {
	// one linear market whose broker is the stub, traded by the account under test
	exchange := accessExchange{access: access}
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Accounts: []string{"acc"}}, exchange, exchange)
	return &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.EnvProd), core.WithMode(core.ModeLive)), Markets: markets, Config: config.NewSpec(&config.Config{})},

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": cfg}),
	}
}

// Embedded execution-backed robots must fail closed: the order managers there
// ignore NoTrade, so the verifier reports instead of flagging the account.
func TestVerifyLiveAccountsFailsClosedWithoutTouchingNoTrade(t *testing.T) {
	cfg := &config.AccountConfig{}
	err := VerifyLiveAccounts(verifyDeps(&banexg.AccountAccess{TradeKnown: true, TradeAllowed: false}, cfg))
	if err == nil || !strings.Contains(err.Error(), "acc") {
		t.Fatalf("expected a failure naming the account, got %v", err)
	}
	if cfg.NoTrade {
		t.Fatal("verify must not mutate NoTrade")
	}
}

func TestVerifyLiveAccountsPassesAllowedAccount(t *testing.T) {
	cfg := &config.AccountConfig{}
	if err := VerifyLiveAccounts(verifyDeps(&banexg.AccountAccess{TradeKnown: true, TradeAllowed: true}, cfg)); err != nil {
		t.Fatalf("unexpected failure: %v", err)
	}
}

func TestVerifyLiveAccountsSkipsNonRealEnv(t *testing.T) {
	deps := verifyDeps(&banexg.AccountAccess{TradeKnown: true}, &config.AccountConfig{})
	deps.Core = &core.State{}
	if err := VerifyLiveAccounts(deps); err != nil {
		t.Fatalf("non-real env must not be checked: %v", err)
	}
}

// positionlessExchange is a broker without a position capability: it implements no PositionFetcher.
type positionlessExchange struct {
	banexg.Venue
	access *banexg.AccountAccess
}

func (e *positionlessExchange) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	return nil, nil
}

func (e *positionlessExchange) FetchBalance(map[string]interface{}) (*banexg.Balances, *errs.Error) {
	return &banexg.Balances{}, nil
}

func (e *positionlessExchange) FetchAccountAccess(map[string]interface{}) (*banexg.AccountAccess, *errs.Error) {
	return e.access, nil
}

// A venue that cannot report positions degrades the account check: the margin mode stays unknown and the account
// is not failed for the missing capability.
func TestVerifyLiveAccountsDegradesWithoutPositionCapability(t *testing.T) {
	exchange := &positionlessExchange{access: &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true}}
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Accounts: []string{"acc"}}, exchange, exchange)
	deps := verifyDeps(nil, &config.AccountConfig{})
	deps.Markets = markets
	if err := VerifyLiveAccounts(deps); err != nil {
		t.Fatalf("a venue without positions must not fail the account: %v", err)
	}
	if exgvenue.Supports[banexg.PositionFetcher](exchange) {
		t.Fatal("test premise: the broker has no position capability")
	}
	if mode := fetchMarginModeFromPositions(exchange, "acc", nil); mode != "" {
		t.Fatalf("margin mode = %q, want unknown", mode)
	}
}

// An account whose market has no broker (a data-only market) has no venue to check: it is skipped, not failed,
// and nothing dereferences a missing exchange.
func TestVerifyLiveAccountsSkipsAccountWithoutTradingVenue(t *testing.T) {
	data := accessExchange{access: &banexg.AccountAccess{TradeKnown: true, TradeAllowed: false}}
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "research"}, data, nil)
	deps := verifyDeps(nil, &config.AccountConfig{})
	deps.Markets = markets
	if _, err := markets.AccountExchange("acc"); !exgvenue.IsNotSupported(err) {
		t.Fatalf("account venue = %v, want not supported", err)
	}
	if err := VerifyLiveAccounts(deps); err != nil {
		t.Fatalf("an account without a trading venue must be skipped: %v", err)
	}
}
