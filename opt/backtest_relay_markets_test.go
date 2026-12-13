package opt

import (
	"slices"
	"sync"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"

	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// relayVenueStub is a fake venue with its own symbol semantics: it names the parts of a pair itself and records
// the pairs it was asked about.
type relayVenueStub struct {
	*backtestRuntimeExchangeStub
	mu    sync.Mutex
	asked []string
	parts map[string][4]string
}

func (e *relayVenueStub) PriceSymbolParts(symbol string) ([4]string, *errs.Error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.asked = append(e.asked, symbol)
	parts, ok := e.parts[symbol]
	if !ok {
		return [4]string{}, errs.NewMsg(errs.CodeParamInvalid, "%s is not a symbol of %s", symbol, e.info.ID)
	}
	return parts, nil
}

func (e *relayVenueStub) askedPairs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.asked)
}

// The temporary runtime that replays unfinished orders for newly selected pairs must keep the per-instrument
// venue of its parent: with two markets, the price parts of a pair are the ones the venue of the pair's own
// market gives, and its dependencies carry both markets.
func TestRelayRuntimeKeepsPerInstrumentVenues(t *testing.T) {
	alpha := &relayVenueStub{backtestRuntimeExchangeStub: newBacktestRuntimeExchangeStub("alpha", banexg.MarketSpot),
		parts: map[string][4]string{"AAA/USDT": {"AAA", "USDT", "", ""}}}
	// venue beta writes its symbols as CODE.SUFFIX and prices them in HKD: nothing a generic parser can know
	beta := &relayVenueStub{backtestRuntimeExchangeStub: newBacktestRuntimeExchangeStub("beta", banexg.MarketSpot),
		parts: map[string][4]string{"0700.HK": {"0700", "HKD", "", ""}}}
	markets := exgmarket.MarketsOf(alpha, beta)
	if got := markets.Labels(); !slices.Equal(got, []string{"alpha_spot", "beta_spot"}) {
		t.Fatalf("market labels = %v", got)
	}
	symbols := catalog.NewCatalog()
	if err := symbols.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "alpha", Kind: orm.KindSpot, Symbol: "AAA/USDT", Base: "AAA", Quote: "USDT"},
		{ID: 2, Scope: "beta", Kind: orm.KindSpot, Symbol: "0700.HK", Base: "0700", Quote: "HKD"},
	}); err != nil {
		t.Fatal(err)
	}
	symbols.BindMarkets(markets)
	process := runtimepkg.NewProcess()
	t.Cleanup(process.Close)
	rt, rtErr := process.NewRuntime(runtimepkg.Options{
		Mode: core.RunModeBackTest, Env: core.RunEnvDryRun, StartAt: 60_000, Markets: markets, SharedSymbols: symbols,
		Config: &config.Config{
			BaseCurrency:  "USDT",
			WalletAmounts: map[string]float64{"USDT": 1_000},
			Accounts:      map[string]*config.AccountConfig{config.DefAcc: {}},
			TimeRange:     &config.TimeTuple{StartMS: 60_000, EndMS: 600_000},
		},
	})
	if rtErr != nil {
		t.Fatal(rtErr)
	}
	t.Cleanup(rt.Shutdown)
	parent := rt.BizDeps()
	state := parent.Core

	group := &engine.PolicyGroup{StartMS: 60_000}
	relay, lite, cleanup, relayErr := newRelayRuntime(parent, symbols, group, 120_000, nil, nil)
	if relayErr != nil {
		t.Fatal(relayErr)
	}
	t.Cleanup(cleanup)
	if lite == nil || lite.runErr != nil {
		t.Fatalf("relay back-test = %+v", lite)
	}
	if relay.Markets != markets || relay.Core == parent.Core || relay.Market == parent.Market || relay.Symbols != symbols {
		t.Fatal("relay runtime must share the parent's markets and catalog and own its core and market state")
	}
	_ = state
	if got := relay.Core.MarketLabels(); !slices.Equal(got, []string{"alpha_spot", "beta_spot"}) {
		t.Fatalf("relay core markets = %v", got)
	}
	for symbol, venue := range map[string]string{"AAA/USDT": "alpha", "0700.HK": "beta"} {
		ins, resolveErr := relay.Symbols.Resolve(symbol)
		if resolveErr != nil {
			t.Fatal(resolveErr)
		}
		market := relay.Symbols.MarketOf(ins)
		if market == nil || market.DataVenueID() != venue {
			t.Fatalf("%s market = %+v, want venue %s", symbol, market, venue)
		}
	}

	prices := relay.Market.Prices
	hk, resolveErr := relay.Symbols.Resolve("0700.HK")
	if resolveErr != nil {
		t.Fatal(resolveErr)
	}
	aaa, resolveErr := relay.Symbols.Resolve("AAA/USDT")
	if resolveErr != nil {
		t.Fatal(resolveErr)
	}
	prices.SetBarPriceAt(60_000, hk, 320)
	prices.SetBarPriceAt(60_000, aaa, 2)
	// prices are keyed by the instrument of each market
	if got := prices.GetPriceSafeExpAt(60_000, hk.ID, "", 0); got != 320 {
		t.Fatalf("0700.HK price = %v, want 320", got)
	}
	if got := prices.GetPriceSafeExpAt(60_000, aaa.ID, "", 0); got != 2 {
		t.Fatalf("AAA/USDT price = %v, want 2", got)
	}
}
