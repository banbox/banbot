package entry

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
)

// A factor run is research: it trades no venue session and has no account, so its notional is the one amount of the
// base currency (wallet_amounts of base_currency), whatever accounts and settlement currencies the same
// configuration declares for a time-series run. The account rules (config.AccountPairs / AccountCapital) do not apply
// to it, and a currency other than the base one is never picked.
func TestFactorNotionalIsTheBaseCurrencyAmount(t *testing.T) {
	cfg := &config.Config{
		BaseCurrency:  "USD",
		WalletAmounts: map[string]float64{"USD": 777, "USDT": 5000},
		Accounts:      map[string]*config.AccountConfig{"crypto": {Venue: "binance", WalletAmounts: map[string]float64{"USDT": 3000}}},
	}
	policy := &config.RunPolicyConfig{Name: "MomentumVol"}
	if got := newFactorBaseConfig(cfg, policy, runner.Weights).InitialNAV; got != 777 {
		t.Fatalf("InitialNAV = %v, want the base currency amount 777", got)
	}
	cfg.WalletAmounts = map[string]float64{"USDT": 5000}
	if got := newFactorBaseConfig(cfg, policy, runner.Weights).InitialNAV; got != 10000 {
		t.Fatalf("InitialNAV = %v, want the default 10000 when the base currency has no amount", got)
	}
}
