package config

import (
	"strings"
	"testing"
)

func TestMarginModeParsedAtEveryLevel(t *testing.T) {
	cfg, err := ParseYmlConfig([]byte(`base_currency: USDT
margin_mode: Isolated
markets:
  crypto: {venue: binance, type: linear, margin_mode: cross}
accounts:
  main: {margin_mode: cross}
  alt: {}
`), "fixture.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.NormalizeRuntime(); err != nil {
		t.Fatal(err)
	}
	if cfg.MarginMode != MarginIsolated || cfg.Accounts["main"].MarginMode != MarginCross || cfg.Markets["crypto"].MarginMode != MarginCross {
		t.Fatalf("parsed %q %q %q", cfg.MarginMode, cfg.Accounts["main"].MarginMode, cfg.Markets["crypto"].MarginMode)
	}
	for _, c := range []struct{ account, market, want string }{
		{"alt", "", MarginIsolated}, {"main", "", MarginCross}, {"alt", "crypto", MarginCross}} {
		if got := cfg.MarginModeOf(c.account, c.market); got != c.want {
			t.Errorf("%s/%s = %s, want %s", c.account, c.market, got, c.want)
		}
	}
	if clone := cfg.Clone(); clone.MarginMode != MarginIsolated {
		t.Fatal("Clone drops margin_mode")
	}
	var unset Config
	if unset.MarginModeOf("a", "m") != MarginCross {
		t.Fatal("default is not cross")
	}
}

func TestMarginModeRejectsUnknownValue(t *testing.T) {
	for _, yml := range []string{"margin_mode: portfolio\n", "accounts: {a: {margin_mode: x}}\n", "markets: {crypto: {venue: binance, type: linear, margin_mode: y}}\n"} {
		cfg, err := ParseYmlConfig([]byte("base_currency: USDT\nmarkets: {crypto: {venue: binance, type: linear}}\n"+yml), "fixture.yml")
		if err != nil {
			// a later markets key replaces the earlier one: the case under test
			cfg, err = ParseYmlConfig([]byte("base_currency: USDT\n"+yml), "fixture.yml")
			if err != nil {
				t.Fatalf("%q: %v", yml, err)
			}
		}
		if cfg.Markets == nil {
			cfg.Markets = SingleMarket("crypto", "binance", "linear")
		}
		err2 := cfg.NormalizeRuntime()
		if err2 == nil || !strings.Contains(err2.Error(), "margin") {
			t.Errorf("%q accepted: %v", yml, err2)
		}
	}
}
