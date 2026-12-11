package exg

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

func TestNewMarketsUsesVenueBoundEnvironmentCredentials(t *testing.T) {
	oldEnv := core.RunEnv
	t.Cleanup(func() { core.RunEnv = oldEnv })
	// the process environment must not leak into a runtime that names its own
	core.RunEnv = core.RunEnvProd

	cfg := &config.Config{
		Env:     core.RunEnvTest,
		Markets: config.SingleMarket("crypto", "binance", "spot"),
		Accounts: map[string]*config.AccountConfig{
			"default": {Venue: "binance", Prod: &config.ApiSecretConfig{APIKey: "runtime-prod"}, Test: &config.ApiSecretConfig{APIKey: "runtime-test"}},
			"legacy":  {Venue: "legacy", Prod: &config.ApiSecretConfig{APIKey: "legacy-prod"}, Test: &config.ApiSecretConfig{APIKey: "legacy-test"}},
		},
	}
	markets, err := NewMarkets(cfg, MarketOptions{Env: cfg.Env, RealAccounts: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(markets.Close)

	exchange, err := markets.Get("crypto").TradeExchange()
	if err != nil {
		t.Fatal(err)
	}
	account := exchange.GetExg().Accounts["default"]
	if account == nil || account.Creds == nil {
		t.Fatalf("runtime exchange account credentials missing: %#v", account)
	}
	if account.Creds.ApiKey != "runtime-test" {
		t.Fatalf("runtime credentials = %q, want runtime-test", account.Creds.ApiKey)
	}
	if other := exchange.GetExg().Accounts["legacy"]; other != nil {
		t.Fatalf("an account bound to another venue reached the binance session: %#v", other)
	}
	if got := markets.Get("crypto").Accounts; len(got) != 1 || got[0] != "default" {
		t.Fatalf("market accounts = %v, want [default]", got)
	}
}
