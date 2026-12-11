package config

import (
	"strings"
	"testing"
)

func TestMarketAdjustIsValidatedAndNormalized(t *testing.T) {
	cfg := &Config{Markets: SingleMarket("crypto", "binance", "linear"), BaseCurrency: "USDT"}
	cfg.Markets["crypto"].Adjust = " Post "
	if err := cfg.NormalizeMarkets(); err != nil {
		t.Fatalf("valid adjust rejected: %v", err)
	}
	if cfg.Markets["crypto"].Adjust != "post" {
		t.Fatalf("adjust not normalized: %q", cfg.Markets["crypto"].Adjust)
	}
	cfg.Markets["crypto"].Adjust = "forward"
	err := cfg.NormalizeMarkets()
	if err == nil || !strings.Contains(err.Short(), "markets.crypto.adjust") {
		t.Fatalf("invalid adjust must name the key, got %v", err)
	}
}
