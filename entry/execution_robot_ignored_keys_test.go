package entry

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/config"
)

// The config loader fills min_open_rate with its default, so a non-zero value alone must not be reported as ignored.
func TestIgnoredExecutionConfigKeysLoaderDefaults(t *testing.T) {
	loaded := func(mutate func(*config.Config)) *config.Config {
		cfg := &config.Config{Markets: config.SingleMarket("crypto", "binance", "spot"), BaseCurrency: "USDT"}
		if mutate != nil {
			mutate(cfg)
		}
		if err := cfg.NormalizeRuntime(); err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	base := loaded(nil)
	if base.MinOpenRate != 0.5 {
		t.Fatalf("loader default changed (%v): update ignoredExecutionConfigKeys", base.MinOpenRate)
	}
	if got := ignoredExecutionConfigKeys(base); len(got) != 0 {
		t.Fatalf("loader defaults reported as ignored: %v", got)
	}
	tests := []struct {
		name   string
		mutate func(*config.Config)
		want   []string
	}{
		{"user min_open_rate", func(c *config.Config) { c.MinOpenRate = 0.8 }, []string{"min_open_rate"}},
		{"explicit default value", func(c *config.Config) { c.MinOpenRate = 0.5 }, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ignoredExecutionConfigKeys(loaded(tt.mutate))
			slices.Sort(got)
			want := slices.Clone(tt.want)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("keys = %v, want %v", got, want)
			}
		})
	}
}
