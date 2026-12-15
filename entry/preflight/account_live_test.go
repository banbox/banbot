package preflight

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// liveVenue is the broker session of a live start: fail decides, per market type and account, the error of every
// private read; down makes the venue unreachable (the public market table fails too).
type liveVenue struct {
	reportVenue
	fail func(marketType, account string) *errs.Error
	down bool
	bal  map[string]float64
}

func (v liveVenue) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	if v.down {
		return nil, errs.NewMsg(errs.CodeNetFail, "dial tcp: connection refused")
	}
	return nil, nil
}

func (v liveVenue) FetchBalance(params map[string]interface{}) (*banexg.Balances, *errs.Error) {
	*v.reads = append(*v.reads, "FetchBalance:"+v.marketType)
	if v.down {
		return nil, errs.NewMsg(errs.CodeNetFail, "dial tcp: connection refused")
	}
	account, _ := params[banexg.ParamAccount].(string)
	if v.fail != nil {
		if err := v.fail(v.marketType, account); err != nil {
			return nil, err
		}
	}
	res := &banexg.Balances{Assets: map[string]*banexg.Asset{}}
	if total, ok := v.bal[v.marketType]; ok {
		res.Assets["USDT"] = &banexg.Asset{Code: "USDT", Free: total, Total: total}
	}
	return res, nil
}

// liveDeps are the dependencies of a live start of the configuration: the venue sessions NewMarkets opens for
// real accounts, every session answered by venue.
func liveDeps(t *testing.T, text string, venue liveVenue) (*biz.RuntimeDeps, *[]string) {
	t.Helper()
	cfg, _ := loadReportConfigText(t, text)
	reads := &[]string{}
	markets, err := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{Env: cfg.Env, RealAccounts: true, New: func(_ string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
		one := venue
		one.reads = reads
		one.marketType, _ = options[banexg.OptMarketType].(string)
		if one.marketType == "" {
			one.marketType = banexg.MarketSpot
		}
		one.access = &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true}
		return &one, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(markets.Close)
	env := core.EnvProd
	if cfg.Env == core.RunEnvTest {
		env = core.EnvTest
	}
	return &biz.RuntimeDeps{
		Env:      &rtenv.Env{Core: core.NewStateWith(core.WithEnv(env), core.WithMode(core.ModeLive)), Markets: markets, Config: config.NewSpec(cfg)},
		Accounts: rtenv.NewAccountBook(cfg.Accounts),
	}, reads
}

const liveTwoTypes = `base_currency: USDT
env: prod
markets:
  fut: {venue: binance, type: linear, profile: crypto}
  spot: {venue: binance, type: spot, profile: crypto}
accounts:
  acc: {venue: binance, prod: {api_key: KEY_SENTINEL, api_secret: S}}
run_policy:
  - {name: X, run_timeframes: [1h]}
`

// An account bound to two market types of its venue is checked on both sessions at a live start: credentials
// that only fail on the second type block the account.
func TestVerifyLiveAccountsChecksEveryMarketType(t *testing.T) {
	deps, reads := liveDeps(t, liveTwoTypes, liveVenue{fail: func(marketType, _ string) *errs.Error {
		if marketType == banexg.MarketSpot {
			return errs.NewMsg(errs.CodeUnauthorized, "invalid key KEY_SENTINEL")
		}
		return nil
	}})
	err := VerifyLiveAccounts(deps)
	if err == nil || !strings.Contains(err.Error(), "acc") || !strings.Contains(err.Error(), "spot") {
		t.Fatalf("a failing second market type must block the account, got %v", err)
	}
	if strings.Contains(err.Error(), "KEY_SENTINEL") {
		t.Fatalf("the failure leaks a credential: %v", err)
	}
	joined := strings.Join(*reads, " ")
	if !strings.Contains(joined, "FetchBalance:linear") || !strings.Contains(joined, "FetchBalance:spot") {
		t.Fatalf("both sessions are read: %v", *reads)
	}
	// both types healthy: the account starts
	deps, _ = liveDeps(t, liveTwoTypes, liveVenue{})
	if err := VerifyLiveAccounts(deps); err != nil {
		t.Fatalf("healthy two-type account: %v", err)
	}
}

// A venue that cannot be reached is a check that could not be performed: the live start is refused, for one
// market type and for several.
func TestVerifyLiveAccountsFailsClosedWhenVenueUnreachable(t *testing.T) {
	single := strings.Replace(liveTwoTypes, "  spot: {venue: binance, type: spot, profile: crypto}\n", "", 1)
	for name, text := range map[string]string{"single": single, "two types": liveTwoTypes} {
		deps, _ := liveDeps(t, text, liveVenue{down: true})
		if err := VerifyLiveAccounts(deps); err == nil || !strings.Contains(err.Error(), "acc") {
			t.Fatalf("%s: an unreachable venue must block the start, got %v", name, err)
		}
	}
}

// The environment test trades the testnet with real credentials: it is checked like prod.
func TestVerifyLiveAccountsChecksTestEnv(t *testing.T) {
	text := strings.Replace(strings.Replace(liveTwoTypes, "env: prod", "env: test", 1), "prod: {", "test: {", 1)
	deps, _ := liveDeps(t, text, liveVenue{down: true})
	if err := VerifyLiveAccounts(deps); err == nil {
		t.Fatal("env test must be checked")
	}
}

// An account the runtime's markets bind to a broker is checked even when the account book holds no
// configuration for it (or marks it no_trade): what decides is that orders can reach a venue under its name.
func TestVerifyLiveAccountsChecksEveryBoundAccount(t *testing.T) {
	for name, cfg := range map[string]*config.AccountConfig{"undeclared": nil, "no_trade": {NoTrade: true}} {
		deps := verifyDeps(&banexg.AccountAccess{TradeKnown: true, TradeAllowed: false}, cfg)
		if err := VerifyLiveAccounts(deps); err == nil || !strings.Contains(err.Error(), "acc") {
			t.Fatalf("%s: a bound account must be checked, got %v", name, err)
		}
	}
}

// Without runtime state nothing says whether the run is real: the check cannot be performed and blocks.
func TestVerifyLiveAccountsRefusesMissingState(t *testing.T) {
	if err := VerifyLiveAccounts(nil); err == nil {
		t.Fatal("nil dependencies must not pass")
	}
	deps := verifyDeps(&banexg.AccountAccess{TradeKnown: true, TradeAllowed: true}, &config.AccountConfig{})
	deps.Core = nil
	if err := VerifyLiveAccounts(deps); err == nil {
		t.Fatal("missing runtime state must not pass")
	}
}

// One amount of wallet_amounts covers the account: with several market types the largest of their wallets is
// held to the floor, at a live start as in the tool.
func TestVerifyLiveAccountsBalanceFloorOverMarketTypes(t *testing.T) {
	text := strings.Replace(liveTwoTypes, "env: prod", "env: prod\nwallet_amounts: {USDT: 900}", 1)
	deps, _ := liveDeps(t, text, liveVenue{bal: map[string]float64{banexg.MarketLinear: 100, banexg.MarketSpot: 200}})
	err := VerifyLiveAccounts(deps)
	if err == nil || !strings.Contains(err.Error(), "wallet_amounts") {
		t.Fatalf("no wallet reaches the floor: %v", err)
	}
	deps, _ = liveDeps(t, text, liveVenue{bal: map[string]float64{banexg.MarketLinear: 10, banexg.MarketSpot: 300}})
	if err := VerifyLiveAccounts(deps); err != nil {
		t.Fatalf("one wallet reaches the floor: %v", err)
	}
	single := strings.Replace(text, "  spot: {venue: binance, type: spot, profile: crypto}\n", "", 1)
	deps, _ = liveDeps(t, single, liveVenue{bal: map[string]float64{banexg.MarketLinear: 100}})
	if err := VerifyLiveAccounts(deps); err == nil || !strings.Contains(err.Error(), "wallet_amounts") {
		t.Fatalf("single type below the floor: %v", err)
	}
}
