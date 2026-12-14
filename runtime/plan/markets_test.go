package plan

import (
	"github.com/banbox/banbot/strat/engine"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
)

// A symbol the configuration names is the instrument of the first configured market (label order) whose data
// venue and label the frozen universe lists it under; an instrument no market covers is outside.
func TestInspectResolvesSymbolsThroughConfiguredMarkets(t *testing.T) {
	const strategyName = "runtime_plan_markets_fixture"
	strat.RegisterStrategy(strategyName, func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{
				RunTimeFrames: []string{"1h"},
			},
		}
	})
	t.Cleanup(func() { engine.UnregisterStrategy(strategyName) })
	req := validRequest(t, strategyName)
	req.ConfigYAML = "base_currency: USDT\n" +
		"markets:\n" +
		"  perp: {venue: binance, type: linear, profile: crypto}\n" +
		"  spot: {venue: binance, type: spot, profile: crypto}\n" +
		"run_policy:\n  - name: " + strategyName + "\n"
	req.ConfigSHA256 = rawHash([]byte(req.ConfigYAML))
	req.MarketUniverse = []MarketSymbolV1{
		{SID: 1, Venue: "binance", Market: "perp", Asset: "crypto", Kind: "perp", Symbol: "BTC/USDT:USDT", ListMS: 1_600_000_000_000},
		{SID: 2, Venue: "binance", Market: "spot", Asset: "crypto", Kind: "spot", Symbol: "BTC/USDT", ListMS: 1_600_000_000_000},
		{SID: 3, Venue: "okx", Market: "spot", Asset: "crypto", Kind: "spot", Symbol: "ETH/USDT", ListMS: 1_600_000_000_000},
	}
	req.MarketUniverseSHA256 = mustMarketUniverseSHA256(t, req.MarketUniverse)
	req.InitialSymbols = []string{"BTC/USDT:USDT", "BTC/USDT"}
	req.InputPairsSHA256 = mustInputPairsSHA256(t, req.InitialSymbols)
	output, err := Inspect(req, t.TempDir())
	if err != nil {
		t.Fatalf("Inspect: %v: %+v", err, output)
	}
	want := map[string]string{"BTC/USDT:USDT": "perp", "BTC/USDT": "spot"}
	for _, item := range output.Requirements {
		if item.PolicyID != strategyName || item.Reason != "primary" {
			continue
		}
		if market, ok := want[item.JobSymbol]; !ok || item.JobExchange != "binance" || item.JobMarket != market ||
			item.TargetExchange != "binance" || item.TargetMarket != market {
			t.Fatalf("primary requirement of the wrong market: %+v", item)
		}
		delete(want, item.JobSymbol)
	}
	if len(want) != 0 {
		t.Fatalf("missing primary requirements: %v in %+v", want, output.Requirements)
	}

	req.InitialSymbols = []string{"ETH/USDT"}
	req.InputPairsSHA256 = mustInputPairsSHA256(t, req.InitialSymbols)
	output, err = Inspect(req, t.TempDir())
	if err == nil || output == nil || !hasUnsupportedCode(output.Unsupported, "symbol_outside_snapshot") {
		t.Fatalf("instrument of a venue no market reads was accepted: output=%+v err=%v", output, err)
	}
	for _, item := range output.Unsupported {
		if item.Code == "symbol_outside_snapshot" && !strings.Contains(item.Message, "outside the configured frozen market") {
			t.Fatalf("unexpected message: %+v", item)
		}
	}
}
