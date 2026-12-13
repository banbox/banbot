package deploy

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg"
)

// A managed paper deployment runs on exactly one market with a trade venue, whatever its market type; the
// preflight, not this selection, decides whether the Hub can serve it.
func TestSoleMarketAcceptsAnyMarketTypeWithTradeVenue(t *testing.T) {
	for _, kind := range []string{banexg.MarketLinear, banexg.MarketInverse, banexg.MarketSpot} {
		root := &config.Config{Markets: map[string]*config.MarketConfig{"m": {Type: kind, Venue: "binance"}}}
		if label, market := SoleMarket(root); label != "m" || market == nil {
			t.Fatalf("%s market refused", kind)
		}
	}
	for name, root := range map[string]*config.Config{
		"nil":       nil,
		"two":       {Markets: map[string]*config.MarketConfig{"a": {Type: "spot", Venue: "x"}, "b": {Type: "linear", Venue: "x"}}},
		"no venue":  {Markets: map[string]*config.MarketConfig{"a": {Type: "spot"}}},
		"no type":   {Markets: map[string]*config.MarketConfig{"a": {Venue: "x"}}},
		"nil entry": {Markets: map[string]*config.MarketConfig{"a": nil}},
	} {
		if _, market := SoleMarket(root); market != nil {
			t.Fatalf("%s accepted", name)
		}
	}
	root := &config.Config{Markets: map[string]*config.MarketConfig{"a": {Type: "spot", Venue: "tushare", Broker: "tiger"}}}
	if _, market := SoleMarket(root); market == nil || market.TradeVenue() != "tiger" {
		t.Fatal("the broker is the trade venue")
	}
}
