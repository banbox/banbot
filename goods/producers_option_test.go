package goods

import (
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banexg"
)

func optMarket(symbol string, strike float64, right string, expiryDay, listDay int64) *banexg.Market {
	m := sharePair(symbol, "XNAS", 0.01)
	m.Spot, m.Option, m.Contract = false, true, true
	m.Type = banexg.MarketOption
	m.Strike, m.OptionType, m.Underlying = strike, right, "AAPL"
	m.Expiry, m.Created, m.ContractSize = expiryDay*refDay, listDay*refDay, 100
	m.Exercise = banexg.ExerciseAmerican
	return m
}

// The option_chain producer is point-in-time: the contracts listed and unexpired at the refresh time, the
// underlying price of the last bar that ended by then placing the moneyness window. The chain is built from the
// options a venue lists (their raw underlying id resolved to the underlying's catalog sid).
func TestOptionChainProducerIsPointInTime(t *testing.T) {
	feed := &lookupVenue{newPairVenue("feed", "", sharePair("AAPL", "XNAS", 0.01), sharePair("MSFT", "XNAS", 0.01),
		optMarket("AAPL-C90", 90, "call", 40, 0), optMarket("AAPL-C100", 100, "call", 40, 0), optMarket("AAPL-P100", 100, "put", 40, 0),
		optMarket("AAPL-C110", 110, "call", 40, 0), optMarket("AAPL-C100-FAR", 100, "call", 200, 0), optMarket("AAPL-C100-NEW", 100, "call", 45, 35))}
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "us_stock", Assets: []string{banexg.AssetStock}}, feed, feed)
	catalog := syncedCatalog(t, markets)
	bars := &fakeBars{bars: map[string][]*banexg.Kline{"AAPL": dailyBars(30, 10, 1_000, 10, 100)}}
	cfg := &config.Config{BaseCurrency: "USD", StakeAmount: 1000, Markets: map[string]*config.MarketConfig{"us_stock": {Venue: "feed"}},
		Policies: []*config.RunPolicyConfig{{Name: "p", Markets: []string{"us_stock"}}}}
	deps := &FilterContext{
		Env:  &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Symbols: catalog, Markets: markets, Config: config.WrapSpec(cfg, "")},
		Refs: NewRefData(), LoadBars: bars.load}
	underlying, err := catalog.Resolve("AAPL")
	if err != nil {
		t.Fatal(err)
	}
	call, err := catalog.Resolve("AAPL-C100")
	if err != nil || catalog.UnderlyingOf(call) == nil || catalog.UnderlyingOf(call).ID != underlying.ID {
		t.Fatalf("the option's raw underlying id resolves to the underlying: %v", err)
	}
	run := func(day int64, args map[string]any) []string {
		t.Helper()
		cfg.Markets["us_stock"].Universe = &config.UniverseConfig{Producer: OptionChainName, Args: args}
		sel, err := RefreshSelection(deps, day*refDay)
		if err != nil {
			t.Fatal(err)
		}
		return entryPairs(sel, "p", "us_stock")
	}
	wantSet(t, "expiry 5..60 days, moneyness 0.95..1.05", run(30, map[string]any{"underlying": "AAPL", "min_days": 5, "max_days": 60,
		"moneyness_low": 0.95, "moneyness_high": 1.05}), "AAPL-C100", "AAPL-P100")
	wantSet(t, "calls, any strike", run(30, map[string]any{"underlying": "AAPL", "max_days": 60, "right": "call"}),
		"AAPL-C90", "AAPL-C100", "AAPL-C110")
	// the contract listed on day 35 is not in the chain of day 30, and is on day 36
	wantSet(t, "before it is listed", run(30, map[string]any{"underlying": "AAPL", "min_days": 5, "max_days": 60, "right": "call", "strike_low": 100, "strike_high": 100}),
		"AAPL-C100")
	wantSet(t, "once listed", run(36, map[string]any{"underlying": "AAPL", "min_days": 3, "max_days": 60, "right": "call", "strike_low": 100, "strike_high": 100}),
		"AAPL-C100", "AAPL-C100-NEW")
	// the bars the producer reads end before the refresh: with no bar the moneyness window cannot be placed
	bars.bars["AAPL"] = nil
	cfg.Markets["us_stock"].Universe = &config.UniverseConfig{Producer: OptionChainName, Args: map[string]any{"underlying": "AAPL", "moneyness_low": 0.9}}
	if _, err := RefreshSelection(deps, 30*refDay); err == nil {
		t.Fatal("a moneyness window without an underlying bar must fail")
	}
	for _, bad := range []map[string]any{{}, {"underlying": "AAPL", "right": "straddle"}, {"underlying": "AAPL", "min_days": 9, "max_days": 3}, {"underlying": "AAPL", "min_days": "x"}} {
		if _, err := newOptionChainProducer(bad); err == nil {
			t.Errorf("accepted args %v", bad)
		}
	}
}
