package rulemap

import (
	"testing"

	"github.com/banbox/banexg"
)

// The truth table of QtyMultiplier: a positive size of a crypto instrument is replaced by 1 unless it is an inverse
// future or swap.
func TestQtyMultiplier(t *testing.T) {
	assets := map[string]bool{"": true, banexg.AssetCrypto: true, banexg.AssetStock: false, banexg.AssetETF: false,
		banexg.AssetIndex: false, banexg.AssetFuture: false, banexg.AssetForex: false, banexg.AssetCFD: false,
		banexg.AssetBond: false, "unknown-class": false}
	for asset, baseUnits := range assets {
		for _, inverse := range []bool{false, true} {
			for _, size := range []float64{-1, 0, 0.0001, 1, 100, 1000000} {
				wantOption := size
				if baseUnits && size > 0 {
					wantOption = 1
				}
				if got := QtyMultiplier(asset, inverse, true, size); got != wantOption {
					t.Errorf("option QtyMultiplier(%q, %v, %v) = %v, want %v", asset, inverse, size, got, wantOption)
				}
				want := size
				if baseUnits && !inverse && size > 0 {
					want = 1
				}
				if got := QtyMultiplier(asset, inverse, false, size); got != want {
					t.Errorf("QtyMultiplier(%q, %v, %v) = %v, want %v", asset, inverse, size, got, want)
				}
			}
		}
	}
}

// The rule facts of the market shapes venues report.
func TestRuleSpecMultiplierOfMarketShapes(t *testing.T) {
	for name, c := range map[string]struct {
		market banexg.Market
		want   float64
	}{
		"linear swap":             {banexg.Market{Contract: true, Swap: true, Linear: true, Settle: "USDT", ContractSize: 0.01}, 1},
		"USDC linear swap":        {banexg.Market{Contract: true, Swap: true, Linear: true, Settle: "USDC", ContractSize: 0.0001}, 1},
		"linear delivery future":  {banexg.Market{Contract: true, Future: true, Linear: true, Settle: "USDT", ContractSize: 0.001, Expiry: 1800000000000}, 1},
		"inverse swap":            {banexg.Market{Contract: true, Swap: true, Inverse: true, Settle: "BTC", ContractSize: 100}, 100},
		"inverse delivery future": {banexg.Market{Contract: true, Future: true, Inverse: true, Settle: "BTC", ContractSize: 10, Expiry: 1800000000000}, 10},
		// options count base units on every venue, coin-settled ones included; the contract size is one venue contract
		"inverse option":              {banexg.Market{Contract: true, Option: true, Inverse: true, Settle: "BTC", ContractSize: 0.01}, 1},
		"linear option":               {banexg.Market{Contract: true, Option: true, Linear: true, Settle: "USDC", ContractSize: 0.1}, 1},
		"linear option of 1000 units": {banexg.Market{Contract: true, Option: true, Linear: true, Settle: "USDT", ContractSize: 1000}, 1},
		"spot":                        {banexg.Market{Spot: true, ContractSize: 0}, 0},
		"stock perpetual":             {banexg.Market{Contract: true, Swap: true, Linear: true, Settle: "USDT", Asset: banexg.AssetCFD, ContractSize: 1}, 1},
		"lot future":                  {banexg.Market{Contract: true, Future: true, Linear: true, Settle: "CNY", Asset: banexg.AssetFuture, ContractSize: 10, Expiry: 1800000000000}, 10},
		"lot FX":                      {banexg.Market{Contract: true, Swap: true, Linear: true, Settle: "USD", Asset: banexg.AssetForex, ContractSize: 100000}, 100000},
	} {
		c.market.Symbol, c.market.Base, c.market.Quote = "BTC/USDT:USDT", "BTC", "USDT"
		spec, err := RuleSpec("venue", &c.market)
		if err != nil || spec.Multiplier != c.want {
			t.Errorf("%s: multiplier %v (%v), want %v", name, spec.Multiplier, err, c.want)
		}
	}
}
