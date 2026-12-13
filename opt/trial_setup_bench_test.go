package opt

import (
	"fmt"
	"testing"

	"github.com/banbox/banbot/config"
)

// BenchmarkDeriveBacktestSnapshot is the config cost of one hyper-parameter trial: every trial derives its own
// Spec (a deep copy of the configuration) from the task spec.
func BenchmarkDeriveBacktestSnapshot(b *testing.B) {
	accounts := make(map[string]*config.AccountConfig)
	for i := 0; i < 8; i++ {
		accounts[fmt.Sprintf("acc%d", i)] = &config.AccountConfig{Venue: "binance", StakeRate: 1,
			Prod: &config.ApiSecretConfig{APIKey: "k", APISecret: "s"}}
	}
	policies := make([]*config.RunPolicyConfig, 0, 4)
	for i := 0; i < 4; i++ {
		policies = append(policies, &config.RunPolicyConfig{Name: fmt.Sprintf("p%d", i), Pairs: []string{"BTC/USDT", "ETH/USDT"},
			Params: map[string]float64{"a": 1, "b": 2, "c": 3}, PairParams: map[string]map[string]float64{"BTC/USDT": {"a": 2}}})
	}
	pairs := make([]string, 50)
	for i := range pairs {
		pairs[i] = fmt.Sprintf("S%d/USDT", i)
	}
	source := config.NewSpec(&config.Config{
		Env: "dry_run", StakeAmount: 100, Pairs: pairs, Policies: policies, Accounts: accounts,
		Markets:       config.SingleMarket("crypto", "binance", "linear"),
		WalletAmounts: map[string]float64{"USDT": 10000}, TimeRange: &config.TimeTuple{StartMS: 1, EndMS: 2},
	})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if deriveBacktestSnapshot(source, 1, 2, pairs, policies) == nil {
			b.Fatal("nil spec")
		}
	}
}
