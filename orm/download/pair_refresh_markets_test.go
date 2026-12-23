package download_test

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Pair selection of a multi-market runtime, end to end over a stored instrument master. The tests live here
// because registering pairs needs storage and the in-memory master is a test double of this package.

func storedCatalog(t *testing.T, quest bool, markets *exgmarket.Markets) *ormCatalog.Catalog {
	t.Helper()
	catalog := catalogtest.NewMemCatalogForTest(t, quest)
	catalog.BindMarkets(markets)
	if _, err := catalog.SyncMarkets(context.Background(), markets, ormCatalog.MarketSyncOptions{NowMS: 1000}); err != nil {
		t.Fatal(err)
	}
	return catalog
}

// venueProducer is a pair producer that offers every instrument of the market it runs for, read from that
// market's own data venue.
type venueProducer struct {
	goods.BaseFilter
	calls []string
}

func (p *venueProducer) Apply(_ *goods.FilterContext, pairs []string, _ int64) ([]string, *errs.Error) {
	return pairs, nil
}

func (p *venueProducer) Produce(deps *goods.FilterContext, _ int64) (*goods.Production, *errs.Error) {
	if deps.Market == nil || deps.Exchange == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "the producer was not scoped to a market")
	}
	if deps.Exchange != deps.Market.DataExchange() {
		return nil, errs.NewMsg(core.ErrRunTime, "market %s was scoped to another venue", deps.Market.Label)
	}
	p.calls = append(p.calls, deps.Market.Label+"@"+exgvenue.VenueID(deps.Exchange))
	table := deps.Exchange.GetCurMarkets()
	var pairs []string
	for _, symbol := range slices.Sorted(maps.Keys(table)) {
		ins, err := orm.NewInstrument(exgvenue.VenueID(deps.Exchange), deps.Exchange.Info(), table[symbol])
		if err == nil && deps.Market.Accepts(ins.Asset, ins.Kind, ins.Inverse, ins.Quote, ins.Settle) {
			pairs = append(pairs, symbol)
		}
	}
	return &goods.Production{Symbols: pairs}, nil
}

// symbolsOf lists the symbols of the selected instruments in selection order.
func symbolsOf(ins []*orm.Instrument) []string {
	res := make([]string, 0, len(ins))
	for _, item := range ins {
		res = append(res, item.Symbol)
	}
	return res
}

// enabledSymbol reports whether an instrument with the symbol is enabled in the core state.
func enabledSymbol(state *core.State, catalog *ormCatalog.Catalog, symbol string) bool {
	for sid := int32(1); sid < 500; sid++ {
		if ins := catalog.BySID(sid); ins != nil && ins.Symbol == symbol && state.PairEnabled(ins.ID) {
			return true
		}
	}
	return false
}

func eachMaster(t *testing.T, run func(t *testing.T, quest bool)) {
	t.Run("postgres", func(t *testing.T) { run(t, false) })
	t.Run("questdb", func(t *testing.T) { run(t, true) })
}

// Static pairs are selected per market: every market registers its own pairs from its own data venue and the
// result is joined in market label order.
func TestRefreshPairListSelectsStaticPairsPerMarket(t *testing.T) {
	eachMaster(t, func(t *testing.T, quest bool) {
		binance := ormtest.NewMarketVenueForTest("binance", banexg.MarketLinear,
			ormtest.CryptoPerpMarketForTest("BTC/USDT:USDT", "BTC", "USDT"), ormtest.CryptoPerpMarketForTest("ETH/USDT:USDT", "ETH", "USDT"),
			ormtest.CryptoSpotMarketForTest("BTC/USDT", "BTC", "USDT"))
		// the vendor lists a share under a code that is a base currency of the crypto market
		feed := ormtest.NewMarketVenueForTest("feed", "", ormtest.StockMarketForTest("AAPL", "XNAS", 0.0001, "America/New_York"),
			ormtest.StockMarketForTest("NVDA", "XNAS", 0.0001, "America/New_York"), ormtest.StockMarketForTest("BTC", "XNAS", 0.0001, "America/New_York"))
		broker := ormtest.NewMarketVenueForTest("brk", "", ormtest.StockMarketForTest("AAPL", "XNAS", 0.01, ""), ormtest.StockMarketForTest("NVDA", "XNAS", 0.01, ""))
		markets := &exgmarket.Markets{}
		crypto := markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, binance, binance)
		stocks := markets.AddMarket(&exgmarket.MarketCtx{Label: "us_stock", Assets: []string{banexg.AssetStock}}, feed, broker)
		catalog := storedCatalog(t, quest, markets)

		cfg := &config.Config{
			BaseCurrency: "USDT",
			Markets: map[string]*config.MarketConfig{
				"crypto":   {Venue: "binance", Type: banexg.MarketLinear, Quote: []string{"USDT"}},
				"us_stock": {Data: "feed", Broker: "brk"},
			},
			// written the way a user does: short names, in no market order
			Pairs: []string{"NVDA", "ETH", "AAPL"},
			Policies: []*config.RunPolicyConfig{
				{Name: "perps", Markets: []string{"crypto"}, Pairs: []string{"BTC"}},
				// "BTC" in the stock market is the share the data vendor lists under that code
				{Name: "shares", Markets: []string{"us_stock"}, Pairs: []string{"BTC"}},
				// no pairs of its own: the root pairs, each in the market that lists it
				{Name: "all"},
			},
		}
		if err := catalog.ResolveConfigSymbols(cfg); err != nil {
			t.Fatal(err)
		}
		if want := []string{"NVDA", "ETH/USDT:USDT", "AAPL"}; !slices.Equal(cfg.Pairs, want) {
			t.Fatalf("resolved pairs = %v, want %v", cfg.Pairs, want)
		}
		if cfg.Policies[0].Pairs[0] != "BTC/USDT:USDT" || cfg.Policies[1].Pairs[0] != "BTC" {
			t.Fatalf("policy pairs = %v / %v, want each resolved in its own market", cfg.Policies[0].Pairs, cfg.Policies[1].Pairs)
		}

		coreState := core.NewStateWith(core.WithMode(core.ModeData))
		coreState.SetPairBanUntil(9999, 1) // a ban of an instrument that is not selected
		binanceLoads, feedLoads, brokerLoads := binance.Loads(), feed.Loads(), broker.Loads()
		deps := &goods.FilterContext{
			Env: &rtenv.Env{Core: coreState, Symbols: catalog, Markets: markets, Config: config.WrapSpec(cfg, "")},
		}
		pairs, err := goods.RefreshPairList(deps, 1000)
		if err != nil {
			t.Fatal(err)
		}
		// crypto before us_stock (label order); inside a market the policy order, then the configured order
		want := []string{"BTC/USDT:USDT", "ETH/USDT:USDT", "BTC", "NVDA", "AAPL"}
		if !slices.Equal(symbolsOf(pairs), want) {
			t.Fatalf("pairs = %v, want %v", pairs, want)
		}
		// every market read its own data venue, and only that one
		if binance.Loads() <= binanceLoads || feed.Loads() <= feedLoads {
			t.Fatalf("data venues were not consulted: binance %d, feed %d loads", binance.Loads()-binanceLoads, feed.Loads()-feedLoads)
		}
		if broker.Loads() != brokerLoads {
			t.Fatalf("pair selection read the broker's market table %d times; a market selects from its data venue", broker.Loads()-brokerLoads)
		}
		// the caller's dependencies stay unscoped
		if deps.Exchange != nil || deps.Market != nil {
			t.Fatal("the per-market scope leaked into the caller's dependencies")
		}
		for _, pair := range want {
			if !enabledSymbol(coreState, catalog, pair) {
				t.Fatalf("%s is not enabled in the runtime core state", pair)
			}
		}
		if banned := coreState.BannedPairs(); len(banned) != 0 {
			t.Fatalf("a ban of a pair that is no longer selected was kept: %v", banned)
		}
		// every pair resolves to an instrument of the market that selected it
		for pair, market := range map[string]*exgmarket.MarketCtx{"ETH/USDT:USDT": crypto, "BTC/USDT:USDT": crypto, "NVDA": stocks, "AAPL": stocks, "BTC": stocks} {
			ins, resolveErr := catalog.Resolve(pair)
			if resolveErr != nil || catalog.MarketOf(ins) != market {
				t.Fatalf("%s resolves to %+v (%v), want an instrument of market %s", pair, ins, resolveErr, market.Label)
			}
		}
		if share, _ := catalog.Resolve("BTC"); share.Asset != banexg.AssetStock || share.Scope != "XNAS" {
			t.Fatalf("BTC of the stock market = %+v, want the share", share)
		}

		// every market decides for itself: crypto has no pair and no universe, which is an error
		cfg.Pairs, cfg.Policies = []string{"AAPL"}, nil
		_, err = goods.RefreshPairList(deps, 2000)
		if err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), "market crypto has no pairs or universe") {
			t.Fatalf("a market without pairs or universe = %v", err)
		}
		// a policy that runs on the stock market only needs nothing from crypto
		cfg.Policies = []*config.RunPolicyConfig{{Name: "shares", Markets: []string{"us_stock"}}}
		if pairs, err = goods.RefreshPairList(deps, 2000); err != nil || !slices.Equal(symbolsOf(pairs), []string{"AAPL"}) {
			t.Fatalf("pairs with one static share = %v, %v", pairs, err)
		}
		if enabledSymbol(coreState, catalog, "BTC/USDT:USDT") {
			t.Fatal("a pair of the previous selection stayed enabled")
		}
		// a static pair in one market does not switch the other market to static pairs: crypto produces from its universe
		cfg.Policies = nil
		cfg.Markets = map[string]*config.MarketConfig{"crypto": {Venue: "binance", Universe: &config.UniverseConfig{Symbols: []string{"BTC"}}}}
		if pairs, err = goods.RefreshPairList(deps, 2500); err != nil || !slices.Equal(symbolsOf(pairs), []string{"BTC/USDT:USDT", "AAPL"}) {
			t.Fatalf("static share next to a crypto universe = %v, %v", pairs, err)
		}
		cfg.Markets = nil

		// a pair no market knows
		cfg.Pairs = []string{"AAPL", "DOGE/USDT:USDT"}
		_, err = goods.RefreshPairList(deps, 3000)
		if err == nil || err.Code != core.ErrInvalidSymbol || !strings.Contains(err.Short(), "DOGE/USDT:USDT is not an instrument of markets crypto, us_stock") {
			t.Fatalf("unknown static pair = %v", err)
		}
		if !enabledSymbol(coreState, catalog, "AAPL") || enabledSymbol(coreState, catalog, "DOGE/USDT:USDT") {
			t.Fatal("a rejected refresh changed the runtime pairs")
		}

		// a pair of a market that is not part of this selection
		only := &exgmarket.Markets{}
		only.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, binance, binance)
		cfg.Pairs = []string{"BTC/USDT:USDT", "AAPL"}
		_, err = goods.RefreshPairList(&goods.FilterContext{
			Env: &rtenv.Env{Core: coreState, Symbols: catalog, Markets: only, Config: config.WrapSpec(cfg, "")},
		}, 4000)
		if err == nil || err.Code != core.ErrInvalidSymbol || !strings.Contains(err.Short(), "AAPL belongs to market us_stock, which is not part of this pair selection") {
			t.Fatalf("static pair of another market = %v", err)
		}

		// the catalog's markets are used when the dependencies name none
		cfg.Pairs = []string{"NVDA", "BTC/USDT:USDT"}
		pairs, err = goods.RefreshPairList(&goods.FilterContext{
			Env: &rtenv.Env{Core: coreState, Symbols: catalog, Config: config.WrapSpec(cfg, "")},
		}, 5000)
		if err != nil || !slices.Equal(symbolsOf(pairs), []string{"BTC/USDT:USDT", "NVDA"}) {
			t.Fatalf("pairs through the catalog's markets = %v, %v", pairs, err)
		}
	})
}

// The rule authority of a market is its broker. Selecting pairs reads the data venue, and must not put the data
// venue's facts back over the broker's.
func TestRefreshPairListKeepsTheBrokersFacts(t *testing.T) {
	eachMaster(t, func(t *testing.T, quest bool) {
		feed := ormtest.NewMarketVenueForTest("feed", "", ormtest.StockMarketForTest("AAPL", "XNAS", 0.0001, "America/New_York"))
		broker := ormtest.NewMarketVenueForTest("brk", "", ormtest.StockMarketForTest("AAPL", "XNAS", 0.01, ""))
		markets := &exgmarket.Markets{}
		markets.AddMarket(&exgmarket.MarketCtx{Label: "us_stock"}, feed, broker)
		catalog := storedCatalog(t, quest, markets)
		before := catalog.Get("XNAS", "AAPL")
		if before == nil || before.Tick != 0.01 || before.TZ != "America/New_York" {
			t.Fatalf("AAPL after the market sync = %+v, want the broker's tick and the data venue's calendar", before)
		}
		cfg := &config.Config{BaseCurrency: "USD", Pairs: []string{"AAPL"}}
		deps := &goods.FilterContext{
			Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeData)), Symbols: catalog, Markets: markets, Config: config.WrapSpec(cfg, "")},
		}
		if pairs, err := goods.RefreshPairList(deps, 2000); err != nil || !slices.Equal(symbolsOf(pairs), []string{"AAPL"}) {
			t.Fatalf("pairs = %v, %v", pairs, err)
		}
		after := catalog.Get("XNAS", "AAPL")
		if after.ID != before.ID || after.Tick != 0.01 {
			t.Fatalf("pair selection replaced the broker's facts with the data venue's: tick %v, want 0.01", after.Tick)
		}
		if after.Ver != before.Ver {
			t.Fatalf("pair selection wrote a new version of an unchanged instrument: ver %d -> %d", before.Ver, after.Ver)
		}
	})
}

// Without static pairs every market produces its own pairs from its own venue. Pair-keyed runtime state needs a
// symbol to mean one instrument, so the same symbol produced by two markets is rejected.
func TestRefreshPairListProducesPerMarketAndKeepsSharedSymbolsApart(t *testing.T) {
	producer := &venueProducer{}
	t.Cleanup(func() { goods.UnregisterFilter("orm-test-venue-producer") })
	goods.MustRegisterFilter("orm-test-venue-producer", func(base goods.BaseFilter) goods.Filter {
		producer.BaseFilter = base
		return producer
	})
	eachMaster(t, func(t *testing.T, quest bool) {
		producer.calls = nil
		cfg := &config.Config{
			BaseCurrency: "USDT",
			PairFilters:  []*config.CommonPairFilter{{Name: "orm-test-venue-producer"}},
		}
		binance := ormtest.NewMarketVenueForTest("binance", banexg.MarketSpot,
			ormtest.CryptoSpotMarketForTest("BTC/USDT", "BTC", "USDT"), ormtest.CryptoSpotMarketForTest("ETH/USDT", "ETH", "USDT"),
			ormtest.CryptoSpotMarketForTest("BTC/USDC", "BTC", "USDC"))
		okx := ormtest.NewMarketVenueForTest("okx", banexg.MarketSpot,
			ormtest.CryptoSpotMarketForTest("SOL/USDT", "SOL", "USDT"), ormtest.CryptoSpotMarketForTest("XRP/BTC", "XRP", "BTC"))

		// two venues: each market's pairs come from its own venue
		markets := &exgmarket.Markets{}
		markets.AddMarket(&exgmarket.MarketCtx{Label: "b_okx", Type: banexg.MarketSpot, Quotes: []string{"USDT"}}, okx, okx)
		markets.AddMarket(&exgmarket.MarketCtx{Label: "a_binance", Type: banexg.MarketSpot}, binance, binance)
		coreState := &core.State{}
		catalog := storedCatalog(t, quest, markets)
		deps := &goods.FilterContext{
			Env: &rtenv.Env{Core: coreState, Symbols: catalog, Markets: markets, Config: config.WrapSpec(cfg, "")},
		}
		pairs, err := goods.RefreshPairList(deps, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"BTC/USDC", "BTC/USDT", "ETH/USDT", "SOL/USDT"}; !slices.Equal(symbolsOf(pairs), want) {
			t.Fatalf("produced pairs = %v, want %v", pairs, want)
		}
		if want := []string{"a_binance@binance", "b_okx@okx"}; !slices.Equal(producer.calls, want) {
			t.Fatalf("producer ran for %v, want %v", producer.calls, want)
		}
		if !enabledSymbol(coreState, catalog, "SOL/USDT") || !enabledSymbol(coreState, catalog, "BTC/USDC") {
			t.Fatal("produced pairs were not stored in the runtime core state")
		}

		// two markets of one venue with disjoint instrument filters are fine
		disjoint := &exgmarket.Markets{}
		disjoint.AddMarket(&exgmarket.MarketCtx{Label: "usdc", Type: banexg.MarketSpot, Quotes: []string{"USDC"}}, binance, binance)
		disjoint.AddMarket(&exgmarket.MarketCtx{Label: "usdt", Type: banexg.MarketSpot, Quotes: []string{"USDT"}}, binance, binance)
		deps = &goods.FilterContext{
			Env: &rtenv.Env{Core: coreState, Symbols: storedCatalog(t, quest, disjoint), Markets: disjoint, Config: config.WrapSpec(cfg, "")},
		}
		if pairs, err = goods.RefreshPairList(deps, 2000); err != nil || !slices.Equal(symbolsOf(pairs), []string{"BTC/USDC", "BTC/USDT", "ETH/USDT"}) {
			t.Fatalf("pairs of disjoint markets = %v, %v", pairs, err)
		}

		// overlapping filters select the same instruments twice: one instrument is selected once
		overlap := &exgmarket.Markets{}
		overlap.AddMarket(&exgmarket.MarketCtx{Label: "all", Type: banexg.MarketSpot}, binance, binance)
		overlap.AddMarket(&exgmarket.MarketCtx{Label: "usdt", Type: banexg.MarketSpot, Quotes: []string{"USDT"}}, binance, binance)
		deps = &goods.FilterContext{
			Env: &rtenv.Env{Core: coreState, Symbols: storedCatalog(t, quest, overlap), Markets: overlap, Config: config.WrapSpec(cfg, "")},
		}
		if pairs, err = goods.RefreshPairList(deps, 3000); err != nil || len(pairs) != 3 {
			t.Fatalf("overlapping markets = %v, %v; want three distinct instruments", symbolsOf(pairs), err)
		}

		// the same symbol listed by two different venues is two instruments, both selected
		second := ormtest.NewMarketVenueForTest("okx", banexg.MarketSpot, ormtest.CryptoSpotMarketForTest("BTC/USDT", "BTC", "USDT"))
		cross := &exgmarket.Markets{}
		cross.AddMarket(&exgmarket.MarketCtx{Label: "a_binance", Type: banexg.MarketSpot, Quotes: []string{"USDT"}}, binance, binance)
		cross.AddMarket(&exgmarket.MarketCtx{Label: "b_okx", Type: banexg.MarketSpot, Quotes: []string{"USDT"}}, second, second)
		deps = &goods.FilterContext{
			Env: &rtenv.Env{Core: coreState, Symbols: storedCatalog(t, quest, cross), Markets: cross, Config: config.WrapSpec(cfg, "")},
		}
		if pairs, err = goods.RefreshPairList(deps, 4000); err != nil || !slices.Equal(symbolsOf(pairs), []string{"BTC/USDT", "ETH/USDT", "BTC/USDT"}) || pairs[0].ID == pairs[2].ID {
			t.Fatalf("one symbol on two venues = %v, %v; want two distinct instruments", symbolsOf(pairs), err)
		}

		// a caller that scopes the dependencies to one venue itself still gets that venue's pairs
		single := exgmarket.MarketsOf(okx)
		market := single.First()
		deps = &goods.FilterContext{
			Env:    &rtenv.Env{Core: coreState, Symbols: storedCatalog(t, quest, single), Config: config.WrapSpec(cfg, "")},
			Market: market, Exchange: okx}
		if pairs, err = goods.RefreshPairList(deps, 5000); err != nil || !slices.Equal(symbolsOf(pairs), []string{"SOL/USDT", "XRP/BTC"}) {
			t.Fatalf("pairs of a directly scoped venue = %v, %v", pairs, err)
		}
	})
}
