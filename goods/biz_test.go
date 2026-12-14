package goods

import (
	"math"
	"math/rand"
	"slices"
	"sync"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func TestFilterRegistrySupportsConcurrentRegistrationAndLookup(t *testing.T) {
	const prefix = "runtime-filter-registry-test-"
	const count = 32
	var wg sync.WaitGroup
	for i := range count {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := prefix + string(rune('a'+i))
			if err := RegisterFilter(name, func(base BaseFilter) Filter { return &ShuffleFilter{BaseFilter: base} }); err != nil {
				t.Errorf("RegisterFilter(%q): %v", name, err)
			}
			t.Cleanup(func() { UnregisterFilter(name) })
			if _, ok := GetFilterFactory(name); !ok {
				t.Errorf("filter %q was not found", name)
			}
		}(i)
	}
	wg.Wait()
}

func TestFilterRegistryRejectsInvalidRegistration(t *testing.T) {
	factory := func(base BaseFilter) Filter { return &ShuffleFilter{BaseFilter: base} }
	for _, test := range []struct {
		name    string
		factory FilterFactory
	}{{factory: factory}, {name: "nil-factory"}} {
		if err := RegisterFilter(test.name, test.factory); err == nil {
			t.Errorf("RegisterFilter(%q) accepted invalid input", test.name)
		}
	}
	const dup = "runtime-filter-duplicate-test"
	if err := RegisterFilter(dup, factory); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { UnregisterFilter(dup) })
	if err := RegisterFilter(dup, factory); err == nil {
		t.Error("duplicate filter registration accepted")
	}
	if err := RegisterProducer(dup, nil); err == nil {
		t.Error("nil producer accepted")
	}
	if _, err := CreateFilter(nil, false); err == nil {
		t.Fatal("CreateFilter accepted nil config")
	}
}

func TestUseFrozenStaticPairsRequiresUnfilteredStrictHistoricalReplay(t *testing.T) {
	newConfig := func() *config.Config {
		cfg := &config.Config{PairMgr: &config.PairMgrConfig{}}
		cfg.BTStrict = true
		cfg.BTNoKlineDownload = true
		return cfg
	}
	backtest := core.NewStateWith(core.WithMode(core.ModeBacktest), core.WithMode(core.ModeBacktest))

	if !useFrozenStaticPairsWithRuntime(newConfig(), backtest, []string{"BTC/USDT:USDT"}) {
		t.Fatal("strict no-download replay did not preserve frozen static pairs")
	}

	tests := []struct {
		name   string
		state  *core.State
		change func(cfg *config.Config)
	}{
		{name: "no static pairs", state: backtest, change: func(*config.Config) {}},
		{name: "pair filters", state: backtest, change: func(cfg *config.Config) {
			cfg.PairFilters = []*config.CommonPairFilter{{Name: "VolumePairFilter"}}
		}},
		{name: "forced filters", state: backtest, change: func(cfg *config.Config) { cfg.PairMgr.ForceFilters = true }},
		{name: "non-strict backtest", state: backtest, change: func(cfg *config.Config) { cfg.BTStrict = false }},
		{name: "kline download allowed", state: backtest, change: func(cfg *config.Config) { cfg.BTNoKlineDownload = false }},
		{name: "not a backtest runtime", state: &core.State{}, change: func(*config.Config) {}},
		{name: "no core state", state: nil, change: func(*config.Config) {}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := newConfig()
			test.change(cfg)
			pairs := []string{"BTC/USDT:USDT"}
			if test.name == "no static pairs" {
				pairs = nil
			}
			if useFrozenStaticPairsWithRuntime(cfg, test.state, pairs) {
				t.Fatal("unexpected frozen static-pair shortcut")
			}
		})
	}
	if useFrozenStaticPairsWithRuntime(nil, backtest, []string{"BTC/USDT:USDT"}) {
		t.Fatal("nil runtime config enabled the frozen static-pair shortcut")
	}
}

func newFilterContext(state *core.State, allowRetired bool) *FilterContext {
	deps := &FilterContext{AllowRetiredPairs: allowRetired}
	deps.Env = &rtenv.Env{Core: state}
	return deps
}

// A factor Weights backtest (AllowRetiredPairs) takes its explicit pairs as the universe without bt_strict and
// bt_no_kline_download: the volume ranking and the minimum-order-cost filter would otherwise empty the pool.
func TestFreezeExplicitPairsForFactorWeightsNeedsNoStrictSwitches(t *testing.T) {
	backtest := core.NewStateWith(core.WithMode(core.ModeBacktest))
	pairs := []string{"600000.SH", "000001.SZ"}
	loose := &config.Config{PairMgr: &config.PairMgrConfig{}} // bt_strict and bt_no_kline_download unset
	if freezeExplicitPairs(newFilterContext(backtest, false), loose, pairs) {
		t.Fatal("an ordinary backtest must keep filtering explicit pairs without the strict switches")
	}
	weights := newFilterContext(backtest, true)
	if !freezeExplicitPairs(weights, loose, pairs) {
		t.Fatal("factor Weights explicit pairs were not frozen without bt_strict/bt_no_kline_download")
	}
	if freezeExplicitPairs(weights, loose, nil) {
		t.Fatal("no pairs cannot be frozen")
	}
	if freezeExplicitPairs(weights, nil, pairs) {
		t.Fatal("nil config froze pairs")
	}
	filtered := &config.Config{PairFilters: []*config.CommonPairFilter{{Name: "VolumePairFilter"}}}
	if freezeExplicitPairs(weights, filtered, pairs) {
		t.Fatal("pair filters apply to named pairs and must not be skipped")
	}
	forced := &config.Config{PairMgr: &config.PairMgrConfig{ForceFilters: true}}
	if freezeExplicitPairs(weights, forced, pairs) {
		t.Fatal("force_filters must not be skipped")
	}
}

func TestUseFrozenStaticPairsWithRuntimeDataModeSkipsVolumeLookup(t *testing.T) {
	cfg := &config.Config{
		PairFilters: []*config.CommonPairFilter{{Name: "VolumePairFilter"}},
		PairMgr:     &config.PairMgrConfig{ForceFilters: true},
	}
	state := core.NewStateWith(core.WithMode(core.ModeData))

	if !useFrozenStaticPairsWithRuntime(cfg, state, []string{"BTC/USDT:USDT"}) {
		t.Fatal("data runtime did not preserve static pairs before the implicit 1h volume lookup")
	}
	if useFrozenStaticPairsWithRuntime(cfg, state, nil) {
		t.Fatal("data runtime accepted an empty static-pair list")
	}
}

func TestBlockFilter(t *testing.T) {
	f := BlockFilter{
		BaseFilter: BaseFilter{
			Name: "BlockFilter",
		},
		Pairs: []string{"BTC/USDT:USDT"},
	}
	src := []string{"BTC/USDT:USDT", "ETH/USDT:USDT"}
	out, err := f.Apply(nil, src, 0)
	if err != nil {
		panic(err)
	}
	if len(out) != 1 || out[0] != "ETH/USDT:USDT" {
		t.Errorf("FAIL BlockFilter, get: %v, expect: %v", out, []string{"ETH/USDT:USDT"})
	}
}

// Block names are kept as configured and resolved when the filter runs, against the market it runs for
// (ormCatalog.Catalog.MarketSymbol): a short name expands with that market's quote preference.
func TestBlockFilterResolvesConfiguredNamesInTheScopedMarket(t *testing.T) {
	runtimeConfig := &config.Config{
		Markets:      config.SingleMarket("crypto", "runtime", banexg.MarketSpot),
		BaseCurrency: "USDT",
		PairMgr:      &config.PairMgrConfig{},
	}
	filters, err := GetPairFiltersWithConfig([]*config.CommonPairFilter{{
		Name:  "BlockFilter",
		Items: map[string]interface{}{"pairs": []string{"ETH", "SOL/USDC", "GHOST"}},
	}}, false, runtimeConfig)
	if err != nil {
		t.Fatal(err)
	}
	block, ok := filters[0].(*BlockFilter)
	if !ok || !slices.Equal(block.Pairs, []string{"ETH", "SOL/USDC", "GHOST"}) {
		t.Fatalf("configured block names = %#v, want them kept as written", filters)
	}

	venue := newPairVenue("runtime", banexg.MarketSpot,
		spotPair("BTC/USDT", "BTC", "USDT"), spotPair("ETH/USDT", "ETH", "USDT"), spotPair("ETH/USDC", "ETH", "USDC"),
		spotPair("SOL/USDC", "SOL", "USDC"), spotPair("SOL/USDT", "SOL", "USDT"))
	markets := &exgmarket.Markets{}
	usdt := markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketSpot}, venue, venue)
	catalog := syncedCatalog(t, markets)
	deps := &FilterContext{
		Env: &rtenv.Env{Core: &core.State{}, Symbols: catalog, Markets: markets, Config: config.WrapSpec(runtimeConfig, "")},
	}
	input := []string{"BTC/USDT", "ETH/USDT", "ETH/USDC", "SOL/USDC", "SOL/USDT"}

	// "ETH" means ETH/USDT here (the base currency is the quote preference); the full symbol is blocked as is
	got, err := block.Apply(deps.forMarket(usdt), slices.Clone(input), 0)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"BTC/USDT", "ETH/USDC", "SOL/USDT"}; !slices.Equal(got, want) {
		t.Fatalf("blocked in the USDT market = %v, want %v", got, want)
	}
	// the market's own quote preference comes first
	usdc := &exgmarket.Markets{}
	usdcMarket := usdc.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketSpot, Quotes: []string{"USDC", "USDT"}}, venue, venue)
	catalog.BindMarkets(usdc)
	got, err = block.Apply(deps.forMarket(usdcMarket), slices.Clone(input), 0)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"BTC/USDT", "ETH/USDT", "SOL/USDT"}; !slices.Equal(got, want) {
		t.Fatalf("blocked in the USDC-first market = %v, want %v", got, want)
	}
	// the whole filter chain reaches the same answer per market
	got, err = FilterPairs(filters, &FilterContext{
		Env: &rtenv.Env{Core: &core.State{}, Symbols: catalog, Markets: usdc, Config: config.WrapSpec(runtimeConfig, "")},
	},
		slices.Clone(input), 0)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"BTC/USDT", "ETH/USDT", "SOL/USDT"}; !slices.Equal(got, want) {
		t.Fatalf("filter chain = %v, want %v", got, want)
	}
	// without a market in scope only the names as written are blocked
	got, err = block.Apply(&FilterContext{
		Env: &rtenv.Env{Symbols: catalog},
	}, slices.Clone(input), 0)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"BTC/USDT", "ETH/USDT", "ETH/USDC", "SOL/USDT"}; !slices.Equal(got, want) {
		t.Fatalf("blocked without a market = %v, want %v", got, want)
	}
}

func TestRefreshPairListWithRuntimeDepsRequiresSymbolState(t *testing.T) {
	_, err := RefreshPairList(&FilterContext{
		Env: &rtenv.Env{},

		Exchange: &runtimeDepsExchange{},
	}, 100)
	if err == nil || err.Code != core.ErrRunTime {
		t.Fatalf("missing runtime symbol state error = %v, want ErrRunTime", err)
	}
}

func TestRefreshPairListWithRuntimeDepsRejectsMissingConfigWithoutTouchingCoreState(t *testing.T) {
	state := ormCatalog.NewCatalogForVenue("runtime")
	coreState := &core.State{}
	coreState.SetPairs([]int32{1}, []int32{2})
	coreState.SetPairBanUntil(3, 1)

	_, err := RefreshPairList(&FilterContext{
		Env: &rtenv.Env{Core: coreState, Symbols: state},

		Exchange: &runtimeDepsExchange{},
	}, 100)
	if err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("config-less refresh error = %v, want ErrBadConfig", err)
	}
	if !coreState.PairEnabled(1) || !coreState.PairEnabled(2) {
		t.Fatalf("runtime pair state changed on rejected refresh: %v", coreState.AdmissionPairs())
	}
	if banned := coreState.BannedPairs(); len(banned) != 1 || banned[0] != 3 {
		t.Fatalf("runtime ban state changed on rejected refresh: %v", banned)
	}

	_, err = RefreshPairList(&FilterContext{
		Env: &rtenv.Env{Symbols: state, Config: config.WrapSpec(&config.Config{}, "")},

		Exchange: &runtimeDepsExchange{},
	}, 100)
	if err == nil || err.Code != core.ErrRunTime {
		t.Fatalf("core-less refresh error = %v, want ErrRunTime", err)
	}
	if _, err = RefreshPairList(nil, 100); err == nil || err.Code != core.ErrRunTime {
		t.Fatalf("nil deps refresh error = %v, want ErrRunTime", err)
	}
}

func TestExplicitAgeFilterRequiresRuntimeCoreState(t *testing.T) {
	filter := &AgeFilter{BaseFilter: BaseFilter{Name: "AgeFilter", AllowEmpty: true}, Min: 1}
	_, err := filter.Apply(&FilterContext{
		Env: &rtenv.Env{Symbols: ormCatalog.NewCatalog()},

		Exchange: &runtimeDepsExchange{},
	}, []string{"BTC/USDT"}, 100)
	if err == nil || err.Code != core.ErrRunTime {
		t.Fatalf("missing runtime core error = %v, want ErrRunTime", err)
	}
	if _, err = filter.Apply(nil, []string{"BTC/USDT"}, 100); err == nil || err.Code != core.ErrRunTime {
		t.Fatalf("nil runtime deps error = %v, want ErrRunTime", err)
	}
}

func TestExplicitVolumeFilterDoesNotFallBackToGlobalConfig(t *testing.T) {
	filter := &VolumePairFilter{}
	_, err := filter.Apply(&FilterContext{
		Env: &rtenv.Env{Symbols: ormCatalog.NewCatalog()},

		Exchange: &runtimeDepsExchange{},
	}, nil, 100)
	if err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("missing runtime config error = %v, want ErrBadConfig", err)
	}
}

type runtimeDepsExchange struct{ banexg.Venue }

func TestShuffleFilterUsesSeedDeterministically(t *testing.T) {
	input := []string{"BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX"}
	want := slices.Clone(input)
	rand.New(rand.NewSource(42)).Shuffle(len(want), func(i, j int) {
		want[i], want[j] = want[j], want[i]
	})
	filter := &ShuffleFilter{Seed: 42}
	for run := 0; run < 2; run++ {
		got, err := filter.Apply(nil, slices.Clone(input), 0)
		if err != nil {
			t.Fatalf("Filter returned error: %v", err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("run %d shuffle = %v, want %v", run, got, want)
		}
	}
}

func TestBetterCorrelationCandidateUsesStableIDTieBreak(t *testing.T) {
	for _, ascending := range []bool{true, false} {
		if !betterCorrelationCandidate(0.5, 1, 0.5, 2, ascending) {
			t.Fatalf("ascending=%v did not prefer lower ID on tie", ascending)
		}
		if betterCorrelationCandidate(0.5, 2, 0.5, 1, ascending) {
			t.Fatalf("ascending=%v preferred higher ID on tie", ascending)
		}
	}
}

func TestBetterCorrelationCandidateTreatsNonFiniteValuesAsWorst(t *testing.T) {
	for _, ascending := range []bool{true, false} {
		if !betterCorrelationCandidate(0.5, 2, math.NaN(), 1, ascending) {
			t.Fatalf("ascending=%v did not prefer finite correlation", ascending)
		}
		if betterCorrelationCandidate(math.Inf(1), 1, 0.5, 2, ascending) {
			t.Fatalf("ascending=%v preferred non-finite correlation", ascending)
		}
		if !betterCorrelationCandidate(math.NaN(), 1, math.Inf(-1), 2, ascending) {
			t.Fatalf("ascending=%v did not use ID tie-break for non-finite correlations", ascending)
		}
	}
}

func TestVolumeMarketSymbolsUsesStableMarketOrder(t *testing.T) {
	cfg := &config.Config{BaseCurrency: "USDT"}
	exchange := newPairVenue("runtime", banexg.MarketSpot)
	exchange.table = banexg.MarketMap{
		"SOL/USDT": {Quote: "USDT"},
		"BTC/USDT": {Quote: "USDT"},
		"ETH/USDT": {Quote: "USDT"},
		"AAA/BTC":  {Quote: "BTC"},
		"RAW-USDT": {Quote: "USDT"},
		"NIL/USDT": nil,
	}
	want := []string{"BTC/USDT", "ETH/USDT", "RAW-USDT", "SOL/USDT"}
	for run := 0; run < 20; run++ {
		if got := volumeMarketSymbols(&FilterContext{
			Env: &rtenv.Env{},
		}, exchange, cfg); !slices.Equal(got, want) {
			t.Fatalf("run %d market symbols = %v, want %v", run, got, want)
		}
	}
	// without any quote currency there is nothing to produce
	if got := volumeMarketSymbols(&FilterContext{
		Env: &rtenv.Env{},
	}, exchange, &config.Config{}); len(got) != 0 {
		t.Fatalf("market symbols without a quote currency = %v", got)
	}
}

// The scoped market decides the candidates: its own `quote` list replaces the configuration's quote currencies
// and its instrument filter applies.
func TestVolumeMarketSymbolsFollowsTheScopedMarket(t *testing.T) {
	cfg := &config.Config{BaseCurrency: "USDT"}
	exchange := newPairVenue("runtime", banexg.MarketSpot,
		spotPair("BTC/USDT", "BTC", "USDT"), spotPair("ETH/USDT", "ETH", "USDT"), spotPair("ETH/BTC", "ETH", "BTC"),
		spotPair("SOL/USDC", "SOL", "USDC"), perpPair("BTC/USDT:USDT", "BTC", "USDT"))
	// GetCurMarkets of this fake is the whole table, so the market filter is what separates spot from perp
	exchange.info.MarketType = ""
	for _, test := range []struct {
		name   string
		market *exgmarket.MarketCtx
		want   []string
	}{
		{"configuration quotes", &exgmarket.MarketCtx{Label: "spot", Type: banexg.MarketSpot}, []string{"BTC/USDT", "ETH/USDT"}},
		{"market quotes", &exgmarket.MarketCtx{Label: "spot", Type: banexg.MarketSpot, Quotes: []string{"BTC", "USDC"}}, []string{"ETH/BTC", "SOL/USDC"}},
		{"market type", &exgmarket.MarketCtx{Label: "perp", Type: banexg.MarketLinear}, []string{"BTC/USDT:USDT"}},
		{"kind filter", &exgmarket.MarketCtx{Label: "perp", Kinds: []string{orm.KindPerp}}, []string{"BTC/USDT:USDT"}},
		{"no type", &exgmarket.MarketCtx{Label: "all"}, []string{"BTC/USDT", "BTC/USDT:USDT", "ETH/USDT"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := volumeMarketSymbols(&FilterContext{
				Env:    &rtenv.Env{},
				Market: test.market}, exchange, cfg); !slices.Equal(got, test.want) {
				t.Fatalf("market symbols = %v, want %v", got, test.want)
			}
		})
	}
}

func TestCompareSymbolVolUsesNumericTotalOrderAndSymbolTieBreak(t *testing.T) {
	items := []*SymbolVol{
		{Symbol: "nan-z", Vol: math.NaN()},
		{Symbol: "tie-z", Vol: 500},
		{Symbol: "close-low", Vol: 1000.25},
		{Symbol: "pos-inf", Vol: math.Inf(1)},
		{Symbol: "close-high", Vol: 1000.5},
		{Symbol: "tie-a", Vol: 500},
		{Symbol: "neg-inf", Vol: math.Inf(-1)},
		{Symbol: "nan-a", Vol: math.NaN()},
	}
	want := []string{"pos-inf", "close-high", "close-low", "tie-a", "tie-z", "neg-inf", "nan-a", "nan-z"}
	permutations := [][]*SymbolVol{
		slices.Clone(items),
		slices.Clone(items),
		slices.Clone(items),
	}
	slices.Reverse(permutations[1])
	permutations[2][0], permutations[2][5] = permutations[2][5], permutations[2][0]
	for index, permutation := range permutations {
		slices.SortFunc(permutation, compareSymbolVol)
		got := make([]string, len(permutation))
		for itemIndex, item := range permutation {
			got[itemIndex] = item.Symbol
		}
		if !slices.Equal(got, want) {
			t.Fatalf("permutation %d volume order = %v, want %v", index, got, want)
		}
	}
}

func TestOffsetFilterOutOfRangeAndNoMutation(t *testing.T) {
	input := []string{"A", "B", "C"}
	got, err := (&OffsetFilter{Offset: 3}).Apply(nil, input, 0)
	if err != nil || len(got) != 0 {
		t.Fatalf("offset>=len = %v, %v; want empty", got, err)
	}
	got, _ = (&OffsetFilter{Offset: 10}).Apply(nil, input, 0)
	if len(got) != 0 {
		t.Fatalf("offset>len = %v; want empty", got)
	}
	got, _ = (&OffsetFilter{Reverse: true, Offset: 1}).Apply(nil, input, 0)
	if !slices.Equal(got, []string{"B", "A"}) {
		t.Fatalf("reverse+offset = %v", got)
	}
	if !slices.Equal(input, []string{"A", "B", "C"}) {
		t.Fatalf("input mutated: %v", input)
	}
}

func TestShuffleFilterDoesNotMutateInput(t *testing.T) {
	input := []string{"BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX"}
	orig := slices.Clone(input)
	if _, err := (&ShuffleFilter{Seed: 7}).Apply(nil, input, 0); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(input, orig) {
		t.Fatalf("input mutated: %v", input)
	}
}

func TestCorrelationTopNDoesNotStick(t *testing.T) {
	f := &CorrelationFilter{TopRate: 0.5}
	if got := correlationTopN(f.TopN, f.TopRate, 4); got != 2 {
		t.Fatalf("topN = %d, want 2", got)
	}
	if f.TopN != 0 {
		t.Fatalf("filter TopN mutated: %d", f.TopN)
	}
	if got := correlationTopN(f.TopN, f.TopRate, 10); got != 5 {
		t.Fatalf("topN after larger refresh = %d, want 5", got)
	}
}

func TestRuntimeDepsWithAllPairlistsDisabled(t *testing.T) {
	cfg := &config.Config{
		PairMgr:     &config.PairMgrConfig{},
		PairFilters: []*config.CommonPairFilter{{Name: "OffsetFilter", Items: map[string]interface{}{"disable": true}}},
	}
	filters, err := GetPairFiltersWithConfig(cfg.PairFilters, false, cfg)
	if err != nil {
		t.Fatalf("GetPairFiltersWithConfig error = %v", err)
	}
	if len(filters) != 0 {
		t.Fatalf("disabled filters were instantiated: %#v", filters)
	}
	// With every pair list disabled and no static pairs the refresh reports a
	// config error instead of indexing an empty filter chain.
	_, err = RefreshPairList(&FilterContext{
		Env: &rtenv.Env{Core: &core.State{}, Symbols: ormCatalog.NewCatalogForVenue("runtime"), Config: config.WrapSpec(cfg, "")},

		Exchange: &runtimeDepsExchange{},
	}, 0)
	if err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("all-disabled refresh error = %v, want ErrBadConfig", err)
	}
}

func TestCreateFilterDecodesBaseFilterDisable(t *testing.T) {
	f, err := CreateFilter(&config.CommonPairFilter{Name: "OffsetFilter", Items: map[string]interface{}{"disable": true, "limit": 3}}, true)
	if err != nil {
		t.Fatal(err)
	}
	if !f.IsDisable() {
		t.Fatal("disable: true not decoded into BaseFilter")
	}
	if f.GetName() != "OffsetFilter" {
		t.Fatalf("name lost: %q", f.GetName())
	}
	if !f.(*OffsetFilter).AllowEmpty {
		t.Fatal("AllowEmpty lost")
	}
}

func TestRefreshPairListWithRuntimeDepsNoPanicWithoutProducer(t *testing.T) {
	newDeps := func(cfg *config.Config) *FilterContext {
		return &FilterContext{
			Env: &rtenv.Env{Core: &core.State{}, Symbols: ormCatalog.NewCatalogForVenue("runtime"), Config: config.WrapSpec(cfg, "")},

			Exchange: &runtimeDepsExchange{},
		}
	}
	if _, err := RefreshPairList(newDeps(&config.Config{}), 0); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("refresh without PairMgr and producer error = %v, want ErrBadConfig", err)
	}
	if _, err := RefreshPairList(newDeps(&config.Config{PairMgr: &config.PairMgrConfig{}}), 0); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("refresh without producer error = %v, want ErrBadConfig", err)
	}
	notProducer := &config.Config{
		PairMgr:     &config.PairMgrConfig{},
		PairFilters: []*config.CommonPairFilter{{Name: "OffsetFilter"}},
	}
	if _, err := RefreshPairList(newDeps(notProducer), 0); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("refresh with a non-producer first filter error = %v, want ErrBadConfig", err)
	}
}

type retiredPairsExchange struct {
	banexg.Venue
	listed map[string]bool
}

func (e *retiredPairsExchange) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "binance", MarketType: "linear"}
}

func (e *retiredPairsExchange) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	if e.listed[symbol] {
		return &banexg.Market{Symbol: symbol}, nil
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "no market")
}

// Only factor Weights backtests (AllowRetiredPairs) re-admit static pairs the exchange no longer lists, and only
// when the catalog has them; a listed symbol dropped by the cost filter and unknown symbols stay dropped.
func TestKeepRetiredStaticPairsGating(t *testing.T) {
	state := ormCatalog.NewCatalog()
	if err := state.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "binance", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
		{ID: 3, Scope: "binance", Kind: orm.KindPerp, Symbol: "ETH/USDT:USDT", Base: "ETH", Quote: "USDT", Settle: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	vols := []*SymbolVol{{Symbol: "BTC/USDT:USDT"}, {Symbol: "MATIC/USDT:USDT"}, {Symbol: "ETH/USDT:USDT"}}
	exchange := &retiredPairsExchange{listed: map[string]bool{"BTC/USDT:USDT": true, "ETH/USDT:USDT": true}}
	cfg := &config.Config{TimeRange: &config.TimeTuple{StartMS: 1000, EndMS: 9000}}
	kept := []string{"BTC/USDT:USDT"}
	for name, deps := range map[string]*FilterContext{
		"flag off (time series / Events / Trade / mixed)": {
			Env:      &rtenv.Env{Symbols: state, Config: config.WrapSpec(cfg, "")},
			Exchange: exchange},
		"no config": {
			Env:               &rtenv.Env{Symbols: state},
			AllowRetiredPairs: true, Exchange: exchange},
		"unknown to catalog (listed ETH is cost-filtered, MATIC unknown)": {
			Env:               &rtenv.Env{Symbols: state, Config: config.WrapSpec(cfg, "")},
			AllowRetiredPairs: true, Exchange: exchange},
	} {
		if got := keepRetiredStaticPairs(deps, vols, kept); !slices.Equal(got, kept) {
			t.Fatalf("%s: pairs = %v, want %v", name, got, kept)
		}
	}
}

type unitValueExchange struct {
	banexg.Venue
	markets banexg.MarketMap
}

func (e *unitValueExchange) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	if market := e.markets[symbol]; market != nil {
		return market, nil
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "no market %s", symbol)
}

func TestPriceFilterMaxUnitValueUsesBuyUnit(t *testing.T) {
	tick := &banexg.Precision{Amount: 1, ModeAmount: banexg.PrecModeTickSize}
	exchange := &unitValueExchange{markets: banexg.MarketMap{
		// crypto: the amount step is the buy unit
		"BTC/USDT": {Precision: &banexg.Precision{Amount: 3}},
		// a stock traded in board lots of 100 shares with a share step of 1
		"LOT": {Precision: tick, Stock: &banexg.StockSpec{LotSize: 100}},
		// buys of at least 200 shares in steps of 1: the unit is one share, whatever the board lot
		"STEP": {Precision: tick, Stock: &banexg.StockSpec{LotSize: 100}, Rules: &banexg.TradeRules{MinBuyQty: 200, BuyQtyStep: 1}},
		// a stock whose rules state the buy step explicitly
		"RULE": {Precision: tick, Rules: &banexg.TradeRules{MinBuyQty: 100, BuyQtyStep: 100}},
		"NONE": {},
	}}
	filter := &PriceFilter{MaxUnitValue: 500}
	cases := []struct {
		symbol string
		price  float64
		want   bool
	}{
		{"BTC/USDT", 100000, true}, // 0.001 * 100000 = 100
		{"BTC/USDT", 600000, false},
		{"LOT", 4, true},   // 100 * 4 = 400
		{"LOT", 6, false},  // 100 * 6 = 600, one share (6) would have passed
		{"STEP", 6, true},  // 1 * 6
		{"RULE", 6, false}, // 100 * 6
		{"NONE", 1e9, true},
		{"MISSING", 1, false},
	}
	for _, c := range cases {
		if got := filter.validatePrice(c.symbol, c.price, exchange); got != c.want {
			t.Errorf("%s @ %v = %v, want %v", c.symbol, c.price, got, c.want)
		}
	}
}

// AllMarkets: this stub is not backed by a banexg base exchange, so it has no market table.
func (e *retiredPairsExchange) AllMarkets() banexg.MarketMap { return nil }

func (e *retiredPairsExchange) CurrencyByCode(string) *banexg.Currency { return nil }
