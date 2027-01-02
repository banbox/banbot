package strat

import (
	"testing"

	"github.com/banbox/banbot/config"
)

func TestRuntimeStakeAmountCap(t *testing.T) {
	for _, test := range []struct {
		name string
		acc  *config.AccountConfig
		want float64
	}{
		{name: "no account", want: 500},
		{name: "account without cap keeps root cap", acc: &config.AccountConfig{}, want: 500},
		{name: "account cap replaces root cap", acc: &config.AccountConfig{MaxStakeAmt: 800}, want: 800},
		{name: "cap applies after stake rate", acc: &config.AccountConfig{StakeRate: 0.25}, want: 250},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := &config.Config{StakeAmount: 1000, MaxStakeAmt: 500}
			if test.acc != nil {
				cfg.Accounts = map[string]*config.AccountConfig{"a": test.acc}
			}
			if got := runtimeStakeAmount(cfg, nil, "a"); got != test.want {
				t.Fatalf("stake = %v, want %v", got, test.want)
			}
		})
	}
}
