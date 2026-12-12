package runtimeplan

import (
	"testing"

	"github.com/banbox/banbot/config"
)

func TestSharedDataVenue(t *testing.T) {
	for _, tc := range []struct {
		name    string
		markets map[string]*config.MarketConfig
		want    string
	}{
		{"no markets", nil, ""},
		{"one market", map[string]*config.MarketConfig{"crypto": {Venue: "binance"}}, "binance"},
		{"two markets on one venue (24x7 and 24x7)", map[string]*config.MarketConfig{"a": {Venue: "binance"}, "b": {Venue: "binance"}}, "binance"},
		{"a session market and a 24x7 market on two venues: no default", map[string]*config.MarketConfig{"cn_stock": {Venue: "tushare"}, "crypto": {Venue: "binance"}}, ""},
	} {
		if got := sharedDataVenue(&config.Config{Markets: tc.markets}); got != tc.want {
			t.Errorf("%s: sharedDataVenue = %q, want %q", tc.name, got, tc.want)
		}
	}
}
