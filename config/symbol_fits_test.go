package config

import (
	"testing"

	"github.com/banbox/banexg"
)

func TestSymbolFitsMarketType(t *testing.T) {
	cases := []struct {
		symbol, market string
		want           bool
	}{
		{"BTC/USDT", banexg.MarketSpot, true},
		{"BTC/USDT:USDT", banexg.MarketSpot, false},
		{"BTC/USDT:USDT", banexg.MarketLinear, true},
		{"BTC/USD:USDC", banexg.MarketLinear, true}, // quoted in USD, settled in a stablecoin
		{"BTC/USD:BTC", banexg.MarketLinear, false},
		{"BTC/USD:BTC", banexg.MarketInverse, true},
		{"BTC/USD:USDC", banexg.MarketInverse, false},
		{"BTC/USDT", banexg.MarketLinear, false},
	}
	for _, c := range cases {
		if got := SymbolFitsMarketType(c.symbol, c.market); got != c.want {
			t.Errorf("%s in %s: got %v", c.symbol, c.market, got)
		}
	}
}
