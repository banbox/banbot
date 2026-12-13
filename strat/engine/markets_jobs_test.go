package engine

import (
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
)

// marketsJobsFixture is a runtime with two markets on two fake venues: market "a" (spot, venue alpha, traded by
// account accA) and market "b" (linear, venue beta, traded by account accB).
type marketsJobsFixture struct {
	alpha, beta banexg.BanExchange
	markets     *exgmarket.Markets
	symbols     *ormCatalog.Catalog
	core        *core.State
	clock       *btime.ClockState
}

const (
	marketsJobsPairA = "AAA/USDT"
	marketsJobsPairB = "BBB/USDT:USDT"
)

func marketsJobsVenue(id, marketType string, symbols ...string) banexg.BanExchange {
	table := make(map[string]*banexg.Market, len(symbols))
	for _, symbol := range symbols {
		base, quote, settle, _ := core.SplitSymbol(symbol)
		table[symbol] = &banexg.Market{
			ID: symbol, Symbol: symbol, Base: base, Quote: quote, Settle: settle, Type: marketType, Active: true,
			Spot: marketType == banexg.MarketSpot, Contract: banexg.IsContract(marketType),
			Swap: banexg.IsContract(marketType), Linear: marketType == banexg.MarketLinear, ContractSize: 1,
		}
	}
	return exgvenue.AsBanExchange(&banexg.Exchange{
		ExgInfo:     &banexg.ExgInfo{ID: id, MarketType: marketType},
		MarketStore: banexg.MarketStore{Markets: table},
	})
}

func newMarketsJobsFixture(t *testing.T) *marketsJobsFixture {
	t.Helper()
	f := &marketsJobsFixture{
		alpha: marketsJobsVenue("alpha", banexg.MarketSpot, marketsJobsPairA, "AAA/USDC"),
		beta:  marketsJobsVenue("beta", banexg.MarketLinear, marketsJobsPairB),
	}
	f.markets = &exgmarket.Markets{}
	f.markets.AddMarket(&exgmarket.MarketCtx{Label: "a", Type: banexg.MarketSpot, Accounts: []string{"accA"}}, f.alpha, f.alpha)
	f.markets.AddMarket(&exgmarket.MarketCtx{Label: "b", Type: banexg.MarketLinear, Accounts: []string{"accB"}}, f.beta, f.beta)
	f.symbols = ormCatalog.NewCatalog()
	if err := f.symbols.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "alpha", Kind: orm.KindSpot, Symbol: marketsJobsPairA, Base: "AAA", Quote: "USDT", ListMs: 1_600_000_000_000},
		{ID: 2, Scope: "beta", Kind: orm.KindPerp, Symbol: marketsJobsPairB, Base: "BBB", Quote: "USDT", Settle: "USDT", ListMs: 1_600_000_000_000},
		{ID: 3, Scope: "alpha", Kind: orm.KindSpot, Symbol: "AAA/USDC", Base: "AAA", Quote: "USDC", ListMs: 1_600_000_000_000},
	}); err != nil {
		t.Fatal(err)
	}
	f.symbols.BindMarkets(f.markets)
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeLive)
	// every configured account is a job owner
	state.SetEnv(core.EnvProd)
	f.core = state
	f.clock = btime.NewClockState(true, nil)
	f.clock.SetTimeMS(1_700_000_000_000)
	return f
}

func (f *marketsJobsFixture) config(policies ...*config.RunPolicyConfig) *config.Config {
	return &config.Config{
		Markets: map[string]*config.MarketConfig{
			"a": {Venue: "alpha", Type: banexg.MarketSpot},
			"b": {Venue: "beta", Type: banexg.MarketLinear},
		},
		BaseCurrency:  "USDT",
		RunTimeframes: []string{"1h"},
		Pairs:         []string{marketsJobsPairA, marketsJobsPairB},
		Accounts: map[string]*config.AccountConfig{
			"accA": {Venue: "alpha"},
			"accB": {Venue: "beta"},
		},
		Policies: policies,
	}
}

// symbolsOf lists the symbols of instruments.
func symbolsOf(items []*orm.Instrument) []string {
	names := make([]string, 0, len(items))
	for _, ins := range items {
		names = append(names, ins.Symbol)
	}
	return names
}

// marketsPairs resolves symbols of the fixture (each listed by one market) to instruments.
func (f *marketsJobsFixture) pairs(t *testing.T, symbols ...string) []*orm.Instrument {
	t.Helper()
	items := make([]*orm.Instrument, 0, len(symbols))
	for _, symbol := range symbols {
		ins, err := f.symbols.Lookup(symbol)
		if err != nil {
			t.Fatal(err)
		}
		items = append(items, ins)
	}
	return items
}

// jobKeys lists the jobs of the state as "account policy pair", sorted.
func marketsJobKeys(state *State, accounts []string, pairs []*orm.Instrument) []string {
	var keys []string
	for _, account := range accounts {
		for _, pair := range pairs {
			for name := range state.JobMapView(account, strat.Key(pair, "1h")) {
				keys = append(keys, account+" "+name+" "+pair.Symbol)
			}
		}
	}
	slices.Sort(keys)
	return keys
}

// Jobs are created per (policy, market, instrument, timeframe, account): a policy restricted to a market only
// gets that market's pairs, and an account only gets jobs for instruments of the markets its venue trades.
func TestLoadStratJobsPerPolicyMarketAndAccount(t *testing.T) {
	const onlyA, everywhere = "markets_jobs_only_a", "markets_jobs_everywhere"
	for _, name := range []string{onlyA, everywhere} {
		strat.RegisterStrategy(name, func(*config.RunPolicyConfig) *strat.TradeStrat {
			return &strat.TradeStrat{
				Spec: strat.Spec{
					RunTimeFrames: []string{"1h"},
				},
			}
		})
		t.Cleanup(func() { strat.UnregisterStrategy(name) })
	}
	f := newMarketsJobsFixture(t)
	cfg := f.config(
		&config.RunPolicyConfig{Name: onlyA, Markets: []string{"a"}},
		&config.RunPolicyConfig{Name: everywhere},
	)
	state := NewStateWithEnv(&rtenv.Env{Core: f.core, Clock: f.clock, Config: config.WrapSpec(cfg, ""), Symbols: f.symbols, Markets: f.markets})
	orders := ormo.NewOrderState()
	state.BindRuntimeOrders(orders)

	cfgPairs := f.pairs(t, cfg.Pairs...)
	// the pairs of a policy are those of its markets
	for _, c := range []struct {
		pol  *config.RunPolicyConfig
		want []string
	}{
		{cfg.Policies[0], []string{marketsJobsPairA}},
		{cfg.Policies[1], []string{marketsJobsPairA, marketsJobsPairB}},
		{&config.RunPolicyConfig{Name: onlyA, Markets: []string{"b"}}, []string{marketsJobsPairB}},
	} {
		got, err := getPolicyPairs(state, f.core, f.symbols, c.pol, cfgPairs)
		if err != nil || !slices.Equal(symbolsOf(got), c.want) {
			t.Fatalf("pairs of policy %s markets %v = %v (%v), want %v", c.pol.Name, c.pol.Markets, got, err, c.want)
		}
	}

	tfScores := map[int32]map[string]float64{1: {"1h": 1}, 2: {"1h": 1}}
	if _, _, err := state.LoadJobs(cfgPairs, tfScores, orders); err != nil {
		t.Fatalf("LoadStratJobs: %v", err)
	}
	got := marketsJobKeys(state, []string{"accA", "accB"}, cfgPairs)
	want := []string{
		"accA " + everywhere + " " + marketsJobsPairA,
		"accA " + onlyA + " " + marketsJobsPairA,
		"accB " + everywhere + " " + marketsJobsPairB,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("jobs = %v, want %v", got, want)
	}
	// each job works on the venue of its instrument's market
	for account, c := range map[string]struct {
		pair  *orm.Instrument
		venue banexg.BanExchange
		label string
	}{"accA": {cfgPairs[0], f.alpha, "a"}, "accB": {cfgPairs[1], f.beta, "b"}} {
		job := state.JobMapView(account, strat.Key(c.pair, "1h"))[everywhere]
		if job == nil {
			t.Fatalf("job of %s on %s is missing", account, c.pair.Symbol)
		}
		if exgvenue.VenueID(Of(job).Eng().EffectiveExchange()) != exgvenue.VenueID(c.venue) {
			t.Fatalf("job of %s on %s uses venue %q", account, c.pair.Symbol, exgvenue.VenueID(Of(job).Eng().EffectiveExchange()))
		}
		if market := state.marketOf(job.Ins); market == nil || market.Label != c.label || !market.TradedBy(account) {
			t.Fatalf("job of %s on %s is in market %+v, want %s", account, c.pair.Symbol, market, c.label)
		}
	}
}

// An account bound to one venue never gets a job for an instrument of another venue, whichever way the job is
// created.
func TestEnsureStratJobSkipsAccountsOfOtherVenues(t *testing.T) {
	f := newMarketsJobsFixture(t)
	state := NewStateWithEnv(&rtenv.Env{Core: f.core, Clock: f.clock, Config: config.WrapSpec(f.config(), ""), Symbols: f.symbols, Markets: f.markets})
	state.BindRuntimeOrders(ormo.NewOrderState())
	state.ensureMaps()
	for _, account := range []string{"accA", "accB"} {
		state.accJobs[account] = map[strat.EnvKey]map[string]*strat.StratJob{}
	}
	stgy := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{Name: "markets_jobs_direct"},
		Spec: strat.Spec{
			Name: "markets_jobs_direct",
		},
	}
	exsB, err := f.symbols.Resolve(marketsJobsPairB)
	if err != nil {
		t.Fatal(err)
	}
	limits, _ := newAccStratLimitsForState(state)
	lockJobsWriteForState(state)
	env := state.initBarEnv(exsB, "1h")
	ensureErr := state.ensureJob(stgy, "1h", exsB, env, core.OdDirtBoth, func(int32, string, int) {}, limits)
	unlockJobsWriteForState(state)
	if ensureErr != nil {
		t.Fatalf("ensure job: %v", ensureErr)
	}
	if job := state.JobMapView("accB", strat.Key(exsB, "1h"))[stgy.Name]; job == nil || job.Account != "accB" {
		t.Fatalf("the account of venue beta got no job for its instrument: %+v", job)
	}
	if jobs := state.JobMapView("accA", strat.Key(exsB, "1h")); len(jobs) != 0 {
		t.Fatalf("the account of venue alpha got jobs for an instrument of venue beta: %v", jobs)
	}
}

func TestResolvePairNamesUsesTheCatalog(t *testing.T) {
	f := newMarketsJobsFixture(t)
	state := NewStateWithEnv(&rtenv.Env{Core: f.core, Clock: f.clock, Config: config.WrapSpec(f.config(), ""), Symbols: f.symbols, Markets: f.markets})
	// a short name expands to the instrument of the market that has it, with the configured quote preference
	// (a short name and the full symbol of one instrument name it once)
	got, err := resolvePairNames(state, &config.RunPolicyConfig{}, "AAA", "BBB", marketsJobsPairB)
	if err != nil || !slices.Equal(symbolsOf(got), []string{marketsJobsPairA, marketsJobsPairB}) {
		t.Fatalf("resolved %v (%v), want [%s %s]", symbolsOf(got), err, marketsJobsPairA, marketsJobsPairB)
	}
	// a policy restricted to a market resolves in that market only
	got, err = resolvePairNames(state, &config.RunPolicyConfig{Markets: []string{"b"}}, "BBB")
	if err != nil || !slices.Equal(symbolsOf(got), []string{marketsJobsPairB}) {
		t.Fatalf("resolved in market b: %v (%v)", got, err)
	}
	if _, err = resolvePairNames(state, &config.RunPolicyConfig{Markets: []string{"b"}}, "AAA"); err == nil ||
		err.Code != core.ErrInvalidSymbol || !strings.Contains(err.Short(), "AAA") {
		t.Fatalf("a name of market a resolved for a policy of market b: %v", err)
	}
	if _, err = resolvePairNames(state, &config.RunPolicyConfig{}, "ZZZ"); err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("unknown name: %v, want invalid symbol", err)
	}
	// a state without markets resolves through the default venue of its catalog
	bare := NewStateWithEnv(&rtenv.Env{Core: f.core, Clock: f.clock, Config: config.WrapSpec(f.config(), ""), Symbols: ormCatalog.NewCatalogForVenue("alpha")})
	if err := bare.Symbols.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "alpha", Kind: orm.KindSpot, Symbol: marketsJobsPairA, Base: "AAA", Quote: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	if got, err = resolvePairNames(bare, nil, marketsJobsPairA); err != nil || len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("no markets: %v (%v)", got, err)
	}
}

// One symbol listed by two markets is two instruments: the sid keys give each its own env, job, strategy mapping and
// forbid entry, and a bare symbol is ambiguous for the catalog until a market label names one.
func TestSameSymbolInTwoMarketsKeepsSeparateState(t *testing.T) {
	const name, symbol = "markets_jobs_same_symbol", "AAA/USDT"
	strat.RegisterStrategy(name, func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{
			Spec: strat.Spec{
				RunTimeFrames: []string{"1h"},
			},
		}
	})
	t.Cleanup(func() { strat.UnregisterStrategy(name) })

	alpha := marketsJobsVenue("alpha", banexg.MarketSpot, symbol)
	beta := marketsJobsVenue("beta", banexg.MarketSpot, symbol)
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "a", Type: banexg.MarketSpot, Accounts: []string{"accA"}}, alpha, alpha)
	markets.AddMarket(&exgmarket.MarketCtx{Label: "b", Type: banexg.MarketSpot, Accounts: []string{"accB"}}, beta, beta)
	symbols := ormCatalog.NewCatalog()
	if err := symbols.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "alpha", Kind: orm.KindSpot, Symbol: symbol, Base: "AAA", Quote: "USDT", ListMs: 1_600_000_000_000},
		{ID: 2, Scope: "beta", Kind: orm.KindSpot, Symbol: symbol, Base: "AAA", Quote: "USDT", ListMs: 1_600_000_000_000},
	}); err != nil {
		t.Fatal(err)
	}
	symbols.BindMarkets(markets)

	// the catalog refuses the bare symbol and asks for the market label
	if _, err := symbols.Lookup(symbol); err == nil || !strings.Contains(err.Short(), "symbol "+symbol+" is ambiguous") ||
		!strings.Contains(err.Short(), "pass the market label") {
		t.Fatalf("bare symbol lookup error = %v, want the ambiguity message", err)
	}
	for label, want := range map[string]int32{"a": 1, "b": 2} {
		if ins, err := symbols.Lookup(symbol, label); err != nil || ins.ID != want {
			t.Fatalf("Lookup(%s, %s) = %+v (%v), want sid %d", symbol, label, ins, err, want)
		}
		if ins, err := symbols.Lookup(label + "@" + symbol); err != nil || ins.ID != want {
			t.Fatalf("Lookup(%s@%s) = %+v (%v), want sid %d", label, symbol, ins, err, want)
		}
	}

	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coreState.Close)
	coreState.SetMode(core.ModeLive)
	coreState.SetEnv(core.EnvProd)
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(1_700_000_000_000)
	cfg := &config.Config{
		Markets: map[string]*config.MarketConfig{
			"a": {Venue: "alpha", Type: banexg.MarketSpot},
			"b": {Venue: "beta", Type: banexg.MarketSpot},
		},
		BaseCurrency:  "USDT",
		RunTimeframes: []string{"1h"},
		Pairs:         []string{"a@" + symbol, "b@" + symbol},
		Accounts: map[string]*config.AccountConfig{
			"accA": {Venue: "alpha"},
			"accB": {Venue: "beta"},
		},
		Policies: []*config.RunPolicyConfig{{Name: name}},
	}
	state := NewStateWithEnv(&rtenv.Env{Core: coreState, Clock: clock, Config: config.WrapSpec(cfg, ""), Symbols: symbols, Markets: markets})
	orders := ormo.NewOrderState()
	state.BindRuntimeOrders(orders)

	// a bare name of a policy that trades both markets is both instruments
	pairs, resolveErr := resolvePairNames(state, cfg.Policies[0], symbol)
	if resolveErr != nil || len(pairs) != 2 || pairs[0].ID == pairs[1].ID {
		t.Fatalf("bare name resolved to %v (%v), want two instruments", pairs, resolveErr)
	}
	pairs, resolveErr = resolvePairNames(state, cfg.Policies[0], cfg.Pairs...)
	if resolveErr != nil || len(pairs) != 2 {
		t.Fatalf("labeled names resolved to %v (%v)", pairs, resolveErr)
	}
	slices.SortFunc(pairs, func(x, y *orm.Instrument) int { return int(x.ID) - int(y.ID) })
	tfScores := map[int32]map[string]float64{1: {"1h": 1}, 2: {"1h": 1}}
	if _, _, loadErr := state.LoadJobs(pairs, tfScores, orders); loadErr != nil {
		t.Fatalf("LoadStratJobs: %v", loadErr)
	}

	keyA, keyB := strat.EnvKey{Sid: 1, TF: "1h"}, strat.EnvKey{Sid: 2, TF: "1h"}
	// two envs, one per instrument
	envA, okA := state.Env(keyA)
	envB, okB := state.Env(keyB)
	if !okA || !okB || envA == envB {
		t.Fatalf("envs: A=%p (%v) B=%p (%v), want two separate envs", envA, okA, envB, okB)
	}
	// two jobs: each account only trades the instrument of its own market
	jobA, jobB := state.LookupJob("accA", keyA, name), state.LookupJob("accB", keyB, name)
	if jobA == nil || jobB == nil || jobA == jobB || jobA.Ins.ID != 1 || jobB.Ins.ID != 2 {
		t.Fatalf("jobs: A=%+v B=%+v, want one job per market instrument", jobA, jobB)
	}
	if state.LookupJob("accA", keyB, name) != nil || state.LookupJob("accB", keyA, name) != nil {
		t.Fatal("an account got the job of the other market's instrument")
	}
	// independent strategy mapping
	stratsView := state.PairStrategiesView()
	if stratsView[1][name] == nil || stratsView[2][name] == nil {
		t.Fatalf("pair strategies = %v, want an entry per sid", stratsView)
	}
	lockJobsWriteForState(state)
	delete(state.pairStrats, 1)
	unlockJobsWriteForState(state)
	if got := state.PairStrategiesView(); got[1] != nil || got[2][name] == nil {
		t.Fatalf("removing sid 1 changed sid 2: %v", got)
	}
	// independent forbid entries
	state.SetForbidJobs(map[strat.EnvKey]map[string]bool{keyA: {name: true}})
	if got := jobForbidType(state, 1, "1h", name); got != 2 {
		t.Fatalf("forbid type of market a = %d, want 2", got)
	}
	if got := jobForbidType(state, 2, "1h", name); got != 0 {
		t.Fatalf("forbid of market a leaked to market b: %d", got)
	}
}
