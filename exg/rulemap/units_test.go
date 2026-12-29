package rulemap_test

import (
	"testing"

	"github.com/banbox/banbot/exg/rulemap"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banexg"
)

func TestQtyMultiplierOfMarkets(t *testing.T) {
	cases := []struct {
		name   string
		market banexg.Market
		want   float64
	}{
		{"linear crypto perpetual", banexg.Market{Contract: true, Swap: true, Linear: true, ContractSize: 0.01}, 1},
		{"linear crypto future", banexg.Market{Contract: true, Future: true, Linear: true, Asset: banexg.AssetCrypto, ContractSize: 100}, 1},
		{"inverse contract", banexg.Market{Contract: true, Swap: true, Inverse: true, ContractSize: 100}, 100},
		{"lot-quoted future", banexg.Market{Contract: true, Future: true, Linear: true, Asset: banexg.AssetFuture, ContractSize: 10}, 10},
		{"crypto option", banexg.Market{Contract: true, Option: true, Linear: true, ContractSize: 0.01}, 1},
		{"spot", banexg.Market{Spot: true, ContractSize: 1}, 1},
		{"unknown stays unknown", banexg.Market{Contract: true, Swap: true, Linear: true}, 0},
	}
	for _, c := range cases {
		if got := rulemap.QtyMultiplier(c.market.Asset, c.market.Inverse, c.market.Option, c.market.ContractSize); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// The catalog and back-test path: KuCoin DOGE/USDT (multiplier 100, lot 1) takes orders of 100 DOGE, 10 USDT at
// 0.1, and a 60 USDT stake buys 600 DOGE worth 60 USDT.
func TestStakeSizingOfALinearContractUsesBaseUnits(t *testing.T) {
	spec, err := rulemap.RuleSpec("kucoin", &banexg.Market{Symbol: "DOGE/USDT:USDT", Base: "DOGE", Quote: "USDT", Settle: "USDT",
		Type: banexg.MarketLinear, Contract: true, Swap: true, Linear: true, Active: true, ContractSize: 100,
		Precision: &banexg.Precision{Amount: 100, ModeAmount: banexg.PrecModeTickSize, Price: 0.00001, ModePrice: banexg.PrecModeTickSize},
		Limits:    banexg.MarketLimits{Amount: banexg.LimitRange{Min: 100}}})
	if err != nil {
		t.Fatal(err)
	}
	resolver, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	rs, err := resolver.Resolve("crypto", &spec)
	if err != nil {
		t.Fatal(err)
	}
	qty, reason := rs.QtyFromCost(rule.Buy, 60, 0.1, 1)
	if reason != 0 || qty != 600 || rs.Notional(0.1, qty) != 60 {
		t.Fatal(qty, rs.Notional(0.1, qty), reason)
	}
}
