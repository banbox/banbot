package goods

import (
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// fakeBars serves stored bars from memory: symbol -> bars ascending by start time. It records every request.
type fakeBars struct {
	mu    sync.Mutex
	bars  map[string][]*banexg.Kline
	calls []string
}

func (f *fakeBars) load(_ *FilterContext, symbols []string, tf string, num int, endMS int64, handle func(string, []*banexg.Kline)) *errs.Error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, tf+"x"+string(rune('0'+num)))
	tfMS := int64(86_400_000)
	if tf == "1h" {
		tfMS = 3_600_000
	}
	for _, symbol := range symbols {
		var upto []*banexg.Kline
		for _, bar := range f.bars[symbol] {
			if bar.Time+tfMS <= endMS {
				copied := *bar
				upto = append(upto, &copied)
			}
		}
		if len(upto) > num {
			upto = upto[len(upto)-num:]
		}
		if len(upto) > 0 {
			handle(symbol, upto)
		}
	}
	return nil
}

// dailyBars makes n daily bars ending the day before endDay, each with the given quote turnover and volume.
func dailyBars(endDay, n int, quote, volume, closePrice float64) []*banexg.Kline {
	res := make([]*banexg.Kline, n)
	for i := range n {
		res[i] = &banexg.Kline{Time: int64(endDay-n+i) * refDay, Open: closePrice, High: closePrice, Low: closePrice, Close: closePrice,
			Volume: volume, Quote: quote}
	}
	return res
}

// chainVenue is a futures data venue with a contract chain: the capability ContractChainFetcher of banexg.
type chainVenue struct {
	*lookupVenue
	chain []*banexg.Market
	main  string
	calls []string
}

func (v *chainVenue) FetchContracts(product string, _ map[string]interface{}) ([]*banexg.Market, *errs.Error) {
	v.calls = append(v.calls, "chain:"+product)
	var res []*banexg.Market
	for _, m := range v.chain {
		if m.Product == product {
			res = append(res, m)
		}
	}
	return res, nil
}

func (v *chainVenue) FetchMainContract(product string, _ map[string]interface{}) (*banexg.Market, *errs.Error) {
	v.calls = append(v.calls, "main:"+product)
	for _, m := range v.chain {
		if m.Product == product && m.Symbol == v.main {
			return m, nil
		}
	}
	return nil, errs.NewMsg(core.ErrRunTime, "no dominant contract of %s", product)
}

func rbContract(symbol string, expiryDay int64, month int) *banexg.Market {
	return &banexg.Market{Symbol: symbol, Base: symbol, Quote: "CNY", Settle: "CNY", ExgReal: "XSGE", Type: banexg.MarketLinear,
		Asset: banexg.AssetFuture, Future: true, Contract: true, Linear: true, Active: true, ContractSize: 10, Underlying: "rb",
		Product: "rb", Expiry: expiryDay * refDay, Precision: pairPrecision(1, 1), Futures: &banexg.FutureSpec{DeliveryMonth: month}}
}

// uniEnv is a runtime with three markets: a crypto perp market, a US stock market and a Chinese futures market.
type uniEnv struct {
	t       *testing.T
	crypto  *exgmarket.MarketCtx
	stocks  *exgmarket.MarketCtx
	futures *exgmarket.MarketCtx
	catalog *ormCatalog.Catalog
	cfg     *config.Config
	bars    *fakeBars
	refs    *RefData
	fut     *chainVenue
	deps    *FilterContext
}

func newUniEnv(t *testing.T) *uniEnv { return newUniEnvWith(t) }

// newUniEnvWith also lists extra instruments at the futures venue.
func newUniEnvWith(t *testing.T, extra ...*banexg.Market) *uniEnv {
	t.Helper()
	binance := &lookupVenue{newPairVenue("binance", banexg.MarketLinear, perpPair("BTC/USDT:USDT", "BTC", "USDT"),
		perpPair("ETH/USDT:USDT", "ETH", "USDT"), perpPair("SOL/USDT:USDT", "SOL", "USDT"))}
	feed := &lookupVenue{newPairVenue("feed", "", sharePair("AAPL", "XNAS", 0.01), sharePair("MSFT", "XNAS", 0.01),
		sharePair("NVDA", "XNAS", 0.01), sharePair("TSLA", "XNAS", 0.01))}
	fut := &chainVenue{lookupVenue: &lookupVenue{newPairVenue("cffex", banexg.MarketLinear,
		rbContract("rb2601", 100, 202601), rbContract("rb2605", 200, 202605), rbContract("rb2610", 300, 202610))}}
	for _, m := range extra {
		fut.table[m.Symbol] = m
	}
	fut.chain = []*banexg.Market{fut.table["rb2610"], fut.table["rb2601"], fut.table["rb2605"]} // unsorted on purpose
	fut.main = "rb2605"
	markets := &exgmarket.Markets{}
	env := &uniEnv{t: t, fut: fut, bars: &fakeBars{bars: map[string][]*banexg.Kline{}}, refs: NewRefData()}
	env.crypto = markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, binance, binance)
	env.futures = markets.AddMarket(&exgmarket.MarketCtx{Label: "cn_future", Type: banexg.MarketLinear, Assets: []string{banexg.AssetFuture}}, fut, fut)
	env.stocks = markets.AddMarket(&exgmarket.MarketCtx{Label: "us_stock", Assets: []string{banexg.AssetStock}}, feed, feed)
	env.catalog = syncedCatalog(t, markets)
	env.cfg = &config.Config{BaseCurrency: "USD", StakeAmount: 1000, Markets: map[string]*config.MarketConfig{
		"crypto": {Venue: "binance"}, "cn_future": {Venue: "cffex"}, "us_stock": {Venue: "feed"}}}
	env.deps = &FilterContext{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Symbols: env.catalog, Markets: markets, Config: config.WrapSpec(env.cfg, "")},

		Refs: env.refs, LoadBars: env.bars.load}
	for _, symbol := range []string{"AAPL", "MSFT", "NVDA", "TSLA"} {
		env.bars.bars[symbol] = dailyBars(30, 10, 1_000, 10, 100)
	}
	for _, symbol := range []string{"BTC/USDT:USDT", "ETH/USDT:USDT", "SOL/USDT:USDT", "rb2601", "rb2605", "rb2610"} {
		env.bars.bars[symbol] = dailyBars(30, 10, 1_000, 10, 100)
	}
	return env
}

// refresh runs the selection at day and returns, per policy name and market label, the selected symbols.
func (e *uniEnv) refresh(day int64) (*Selection, *errs.Error) {
	e.t.Helper()
	return RefreshSelection(e.deps, day*refDay)
}

func entryPairs(sel *Selection, policy, label string) []string {
	for _, entry := range sel.Entries {
		name := ""
		if entry.Policy != nil {
			name = entry.Policy.Name
		}
		if name == policy && entry.Market != nil && entry.Market.Label == label {
			return entry.Pairs()
		}
	}
	return nil
}

func wantSet(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

// A static pair in one market must not turn the other markets static: market A trades its named pairs while
// market B produces from its universe.
func TestSelectionStaticPairsInOneMarketDoNotDisableUniversesInOthers(t *testing.T) {
	env := newUniEnv(t)
	env.deps.Core.SetMode(core.ModeLive) // live: the futures venue names the dominant contract
	env.cfg.Pairs = []string{"ETH/USDT:USDT"}
	env.cfg.Markets["us_stock"].Universe = &config.UniverseConfig{Symbols: []string{"MSFT", "AAPL"}}
	env.cfg.Markets["cn_future"].Universe = &config.UniverseConfig{Future: &config.FutureUniverseConfig{Product: "rb", Mode: "main"}}
	sel, err := env.refresh(30)
	if err != nil {
		t.Fatal(err)
	}
	wantSet(t, "crypto (named)", entryPairs(sel, "", "crypto"), "ETH/USDT:USDT")
	wantSet(t, "us_stock (universe)", entryPairs(sel, "", "us_stock"), "MSFT", "AAPL")
	wantSet(t, "cn_future (universe)", entryPairs(sel, "", "cn_future"), "rb2605")
	sources := map[string]string{}
	for _, entry := range sel.Entries {
		sources[entry.Market.Label] = entry.Source
	}
	if sources["crypto"] != SourcePairs || sources["us_stock"] != SourceUniverse || sources["cn_future"] != SourceUniverse {
		t.Fatalf("sources = %v", sources)
	}
	// the union keeps market label order (cn_future, crypto, us_stock)
	wantSet(t, "union", sel.Pairs(), "rb2605", "ETH/USDT:USDT", "MSFT", "AAPL")
}

func TestSelectionMarketWithoutPairsOrUniverseIsAnError(t *testing.T) {
	env := newUniEnv(t)
	env.cfg.Pairs = []string{"AAPL"}
	// cn_future and crypto have neither pairs nor a universe
	_, err := env.refresh(30)
	if err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), "market cn_future has no pairs or universe") {
		t.Fatalf("refresh = %v, want the market named", err)
	}
	// the policy that does not run on those markets is fine
	env.cfg.Policies = []*config.RunPolicyConfig{{Name: "shares", Markets: []string{"us_stock"}}}
	sel, err := env.refresh(30)
	if err != nil {
		t.Fatal(err)
	}
	wantSet(t, "shares", entryPairs(sel, "shares", "us_stock"), "AAPL")
	if len(sel.Entries) != 1 {
		t.Fatalf("entries = %d, want only the market the policy runs on", len(sel.Entries))
	}
	// a policy universe is the source of every market the policy runs on
	env.cfg.Policies = []*config.RunPolicyConfig{{Name: "all", Universe: &config.UniverseConfig{Symbols: []string{"AAPL"}}}}
	if _, err = env.refresh(30); err == nil || !strings.Contains(err.Short(), "run_policy all: market cn_future: ") {
		t.Fatalf("a symbols universe is read in every market of the policy: %v", err)
	}
	// the markets of a policy must be part of the selection
	env.cfg.Policies = []*config.RunPolicyConfig{{Name: "ghost", Markets: []string{"moon"}, Universe: &config.UniverseConfig{}}}
	if _, err = env.refresh(30); err == nil || !strings.Contains(err.Short(), "run_policy ghost: market moon is not part of this pair selection") {
		t.Fatalf("policy naming an unknown market = %v", err)
	}
}

func TestSelectionUnknownNamesAreErrors(t *testing.T) {
	cases := []struct {
		name  string
		setup func(env *uniEnv)
		want  string
	}{
		{"pair no market lists", func(e *uniEnv) { e.cfg.Pairs = []string{"AAPL", "DOGE/USDT:USDT"} },
			"DOGE/USDT:USDT is not an instrument of markets"},
		{"policy pair outside its markets", func(e *uniEnv) {
			e.cfg.Policies = []*config.RunPolicyConfig{{Name: "perps", Markets: []string{"crypto"}, Pairs: []string{"AAPL"}}}
		}, "run_policy perps: AAPL is not an instrument of market crypto"},
		{"wrong name in universe symbols", func(e *uniEnv) {
			e.cfg.Markets["us_stock"].Universe = &config.UniverseConfig{Symbols: []string{"AAPL", "AAPLL"}}
			e.cfg.Markets["crypto"].Universe = &config.UniverseConfig{Symbols: []string{"BTC"}}
			e.cfg.Markets["cn_future"].Universe = &config.UniverseConfig{Symbols: []string{"rb2601"}}
		}, "AAPLL is not an instrument of"},
		{"universe symbol of another market", func(e *uniEnv) {
			e.cfg.Policies = []*config.RunPolicyConfig{{Name: "p", Markets: []string{"us_stock"}, Universe: &config.UniverseConfig{Symbols: []string{"BTC/USDT:USDT"}}}}
		}, "BTC/USDT:USDT is not an instrument of"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newUniEnv(t)
			c.setup(env)
			sel, err := env.refresh(30)
			if err == nil || !strings.Contains(err.Short(), c.want) {
				t.Fatalf("refresh = %v / %v, want an error containing %q", sel, err, c.want)
			}
			if sel != nil {
				t.Fatal("a failed refresh must not return a selection")
			}
		})
	}
}

// policy.pairs > policy.universe > top-level pairs > market universe > pairlists.
func TestSelectionPrecedence(t *testing.T) {
	cfgUniverse := func(symbols ...string) *config.UniverseConfig { return &config.UniverseConfig{Symbols: symbols} }
	cases := []struct {
		name   string
		policy *config.RunPolicyConfig
		pairs  []string
		market *config.UniverseConfig
		want   []string
		source string
	}{
		{"policy pairs win", &config.RunPolicyConfig{Name: "p", Pairs: []string{"NVDA"}, Universe: cfgUniverse("TSLA")}, []string{"AAPL"}, cfgUniverse("MSFT"), []string{"NVDA"}, SourcePairs},
		{"policy universe over global pairs", &config.RunPolicyConfig{Name: "p", Universe: cfgUniverse("TSLA")}, []string{"AAPL"}, cfgUniverse("MSFT"), []string{"TSLA"}, SourceUniverse},
		{"global pairs over the market universe", &config.RunPolicyConfig{Name: "p"}, []string{"AAPL"}, cfgUniverse("MSFT"), []string{"AAPL"}, SourcePairs},
		{"market universe", &config.RunPolicyConfig{Name: "p"}, nil, cfgUniverse("MSFT"), []string{"MSFT"}, SourceUniverse},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newUniEnv(t)
			c.policy.Markets = []string{"us_stock"}
			env.cfg.Policies = []*config.RunPolicyConfig{c.policy}
			env.cfg.Pairs = c.pairs
			env.cfg.Markets["us_stock"].Universe = c.market
			sel, err := env.refresh(30)
			if err != nil {
				t.Fatal(err)
			}
			wantSet(t, "selection", entryPairs(sel, "p", "us_stock"), c.want...)
			if sel.Entries[0].Source != c.source {
				t.Fatalf("source = %s, want %s", sel.Entries[0].Source, c.source)
			}
		})
	}
	// pairlists are the default universe of a market that has no other source
	env := newUniEnv(t)
	env.cfg.Policies = []*config.RunPolicyConfig{{Name: "p", Markets: []string{"us_stock"}}}
	env.cfg.PairFilters = []*config.CommonPairFilter{{Name: "VolumePairList", Items: map[string]interface{}{"back_period": "1d", "limit": 2}}}
	env.bars.bars["NVDA"] = dailyBars(30, 10, 9_000, 10, 100)
	env.bars.bars["TSLA"] = dailyBars(30, 10, 5_000, 10, 100)
	sel, err := env.refresh(30)
	if err != nil {
		t.Fatal(err)
	}
	// the legacy ranking is close * volume: every share has 1000 apart from the two with larger turnover
	wantSet(t, "pairlists", entryPairs(sel, "p", "us_stock"), "AAPL", "MSFT")
	if sel.Entries[0].Source != SourcePairlists {
		t.Fatalf("source = %s", sel.Entries[0].Source)
	}
}

// Two policies resolving to the same market and universe share one production; policies with different
// universes get their own instruments on the same market.
func TestSelectionPerPolicyInstruments(t *testing.T) {
	env := newUniEnv(t)
	env.cfg.Policies = []*config.RunPolicyConfig{
		{Name: "a", Markets: []string{"us_stock"}, Universe: &config.UniverseConfig{Symbols: []string{"AAPL", "MSFT"}}},
		{Name: "b", Markets: []string{"us_stock", "crypto"}, Pairs: []string{"ETH/USDT:USDT", "NVDA"}},
	}
	sel, err := env.refresh(30)
	if err != nil {
		t.Fatal(err)
	}
	if len(sel.Entries) != 3 {
		t.Fatalf("entries = %d, want 3 (a/us_stock, b/crypto, b/us_stock)", len(sel.Entries))
	}
	policyPairs := func(id string) []string {
		var res []string
		for _, ins := range sel.ForPolicy(id) {
			res = append(res, ins.Symbol)
		}
		return res
	}
	wantSet(t, "policy a", policyPairs(env.cfg.Policies[0].ID()), "AAPL", "MSFT")
	wantSet(t, "policy b", policyPairs(env.cfg.Policies[1].ID()), "ETH/USDT:USDT", "NVDA")
	wantSet(t, "union", sel.Pairs(), "ETH/USDT:USDT", "AAPL", "MSFT", "NVDA")
	if got := sel.ForMarket("crypto"); len(got) != 1 || got[0].Symbol != "ETH/USDT:USDT" {
		t.Fatalf("ForMarket(crypto) = %v", got)
	}
}

// Index members at the refresh time: the membership table is point-in-time, so a back-test that refreshes at
// two times gets two sets.
func TestUniverseIndexMembersArePointInTime(t *testing.T) {
	env := newUniEnv(t)
	sid := func(symbol string) int32 {
		ins, err := env.catalog.Resolve(symbol)
		if err != nil {
			t.Fatal(err)
		}
		return ins.ID
	}
	group := refdata.IndexGroup("NDX")
	env.refs.SetMembership(refdata.NewMembershipIndex([]*refdata.Membership{
		{Group: group, Sid: sid("AAPL"), StartMS: 10 * refDay},
		{Group: group, Sid: sid("MSFT"), StartMS: 10 * refDay, EndMS: 50 * refDay},
		{Group: group, Sid: sid("NVDA"), StartMS: 10 * refDay},
		{Group: group, Sid: sid("TSLA"), StartMS: 50 * refDay},
		{Group: group, Sid: sid("BTC/USDT:USDT"), StartMS: 10 * refDay}, // another market's instrument
	}))
	env.cfg.Markets["us_stock"].Universe = &config.UniverseConfig{Index: "NDX"}
	env.cfg.Policies = []*config.RunPolicyConfig{{Name: "p", Markets: []string{"us_stock"}}}
	for _, c := range []struct {
		day  int64
		want []string
	}{
		{5, nil}, {20, []string{"AAPL", "MSFT", "NVDA"}}, {60, []string{"AAPL", "NVDA", "TSLA"}},
	} {
		sel, err := env.refresh(c.day)
		if c.want == nil {
			if err != nil || len(entryPairs(sel, "p", "us_stock")) != 0 {
				t.Fatalf("day %d before any member = %v, %v", c.day, entryPairs(sel, "p", "us_stock"), err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		wantSet(t, "index members", entryPairs(sel, "p", "us_stock"), c.want...)
	}

	// ranked: the 2 most traded members at each time
	env.bars.bars["AAPL"] = dailyBars(25, 10, 3_000, 10, 100)
	env.bars.bars["MSFT"] = dailyBars(25, 10, 7_000, 10, 100)
	env.bars.bars["NVDA"] = dailyBars(25, 10, 5_000, 10, 100)
	env.bars.bars["TSLA"] = dailyBars(25, 10, 9_000, 10, 100)
	env.cfg.Markets["us_stock"].Universe = &config.UniverseConfig{Index: "index:NDX", TopBy: config.TopByAmount, Max: 2, BackPeriod: "5d"}
	sel, err := env.refresh(60)
	if err != nil {
		t.Fatal(err)
	}
	wantSet(t, "ranked at day 60", entryPairs(sel, "p", "us_stock"), "TSLA", "NVDA")
	env.deps.ConfigView().PairMgr = &config.PairMgrConfig{} // no cron: instruments without turnover stay candidates
	sel, err = env.refresh(30)
	if err != nil {
		t.Fatal(err)
	}
	wantSet(t, "ranked at day 30", entryPairs(sel, "p", "us_stock"), "MSFT", "NVDA")
	// an unknown index is an error naming the group, never an empty universe
	env.cfg.Markets["us_stock"].Universe = &config.UniverseConfig{Index: "NOPE"}
	env.refs.SetMembership(nil)
	env.refs.SetMembership(refdata.NewMembershipIndex([]*refdata.Membership{{Group: group, Sid: sid("AAPL"), StartMS: 10 * refDay}}))
	if _, err = env.refresh(30); err == nil || !strings.Contains(err.Short(), "index:NOPE has no stored rows") {
		t.Fatalf("unknown index = %v", err)
	}
}

// The dominant contract and the chain of a futures product come from the data venue's ContractChainFetcher, and
// the production carries the roll metadata.
func TestUniverseFutureMainAndChain(t *testing.T) {
	env := newUniEnv(t)
	env.deps.Core.SetMode(core.ModeLive)
	env.cfg.Policies = []*config.RunPolicyConfig{
		{Name: "main", Markets: []string{"cn_future"}, Universe: &config.UniverseConfig{Future: &config.FutureUniverseConfig{Product: "rb", Mode: config.FutureModeMain}}},
		{Name: "chain", Markets: []string{"cn_future"}, Universe: &config.UniverseConfig{Future: &config.FutureUniverseConfig{Product: "rb", Mode: config.FutureModeChain, Depth: 2}}},
	}
	sel, err := env.refresh(50)
	if err != nil {
		t.Fatal(err)
	}
	wantSet(t, "main", entryPairs(sel, "main", "cn_future"), "rb2605")
	wantSet(t, "chain (nearest two, ascending expiry)", entryPairs(sel, "chain", "cn_future"), "rb2601", "rb2605")
	if !slices.Contains(env.fut.calls, "main:rb") || !slices.Contains(env.fut.calls, "chain:rb") {
		t.Fatalf("the data venue was not asked for the chain and the dominant contract: %v", env.fut.calls)
	}
	sets := sel.Contracts()
	if len(sets) != 2 {
		t.Fatalf("contract sets = %d, want one per universe", len(sets))
	}
	byMode := map[string]*ContractSet{}
	for _, set := range sets {
		byMode[set.Mode] = set
	}
	mainSet := byMode[config.FutureModeMain]
	if mainSet.Product != "rb" || mainSet.Main != "rb2605" || mainSet.AsOfMS != 50*refDay || len(mainSet.Chain) != 3 {
		t.Fatalf("main set = %+v", mainSet)
	}
	if mainSet.Chain[0].Symbol != "rb2601" || mainSet.Chain[2].Symbol != "rb2610" || mainSet.Chain[0].ExpiryMS != 100*refDay ||
		mainSet.Chain[1].DeliveryMonth != 202605 || !mainSet.Chain[1].Main || mainSet.Chain[0].Main {
		t.Fatalf("main chain = %+v", mainSet.Chain)
	}
	if got, ok := mainSet.MainContract(); !ok || got.Symbol != "rb2605" {
		t.Fatalf("MainContract = %+v, %v", got, ok)
	}
	chainSet := byMode[config.FutureModeChain]
	if len(chainSet.Chain) != 2 || chainSet.Chain[0].Symbol != "rb2601" {
		t.Fatalf("chain set = %+v", chainSet.Chain)
	}

	// min_days drops the contract about to expire; the roll between two refreshes is a RollChange
	env.cfg.Policies = []*config.RunPolicyConfig{{Name: "chain", Markets: []string{"cn_future"},
		Universe: &config.UniverseConfig{Future: &config.FutureUniverseConfig{Product: "rb", Mode: config.FutureModeChain, MinDays: 60}}}}
	sel, err = env.refresh(50)
	if err != nil {
		t.Fatal(err)
	}
	wantSet(t, "chain without the contract expiring within 60 days", entryPairs(sel, "chain", "cn_future"), "rb2605", "rb2610")
	env.cfg.Policies = []*config.RunPolicyConfig{{Name: "p", Markets: []string{"cn_future"}}}
	env.cfg.Markets["cn_future"].Universe = &config.UniverseConfig{Future: &config.FutureUniverseConfig{Product: "rb"}}
	before, err := env.refresh(50)
	if err != nil {
		t.Fatal(err)
	}
	env.fut.main = "rb2610"
	after, err := env.refresh(120)
	if err != nil {
		t.Fatal(err)
	}
	rolls := DiffContracts(before.Contracts(), after.Contracts())
	if len(rolls) != 1 || rolls[0] != (RollChange{Product: "rb", From: "rb2605", To: "rb2610", AtMS: 120 * refDay}) {
		t.Fatalf("rolls = %+v", rolls)
	}
	if got := DiffContracts(after.Contracts(), after.Contracts()); len(got) != 0 {
		t.Fatalf("no roll expected, got %+v", got)
	}
	if got := DiffContracts(nil, after.Contracts()); len(got) != 1 || got[0].From != "" || got[0].To != "rb2610" {
		t.Fatalf("a new product is a roll from nothing: %+v", got)
	}

	// a venue without a contract chain is a typed error, not an empty universe
	env.cfg.Markets["cn_future"].Universe = nil
	env.cfg.Markets["us_stock"].Universe = &config.UniverseConfig{Future: &config.FutureUniverseConfig{Product: "rb"}}
	env.cfg.Markets["crypto"].Universe = &config.UniverseConfig{Symbols: []string{"BTC"}}
	env.cfg.Policies = []*config.RunPolicyConfig{{Name: "x", Markets: []string{"us_stock"}}}
	if _, err = env.refresh(50); err == nil || !strings.Contains(err.Short(), "contract chain") || !exgvenue.IsNotSupported(err) {
		t.Fatalf("a venue without a chain = %v", err)
	}
}

// A back-test never asks the venue (it lists what trades now): the chain is rebuilt from the instrument master
// at the refresh time and the dominant contract is the most traded one of the last session.
func TestUniverseFutureBacktestUsesTheMasterAndBars(t *testing.T) {
	env := newUniEnv(t)
	env.cfg.Markets["cn_future"].Universe = &config.UniverseConfig{Future: &config.FutureUniverseConfig{Product: "rb"}}
	env.cfg.Policies = []*config.RunPolicyConfig{{Name: "p", Markets: []string{"cn_future"}}}
	env.bars.bars["rb2601"] = dailyBars(50, 5, 8_000, 10, 100)
	env.bars.bars["rb2605"] = dailyBars(50, 5, 2_000, 10, 100)
	// at day 50 rb2601 is the most traded; at day 120 it has expired and rb2605 / rb2610 are left
	sel, err := env.refresh(50)
	if err != nil {
		t.Fatal(err)
	}
	wantSet(t, "dominant at day 50", entryPairs(sel, "p", "cn_future"), "rb2601")
	sel, err = env.refresh(120)
	if err != nil {
		t.Fatal(err)
	}
	wantSet(t, "dominant at day 120", entryPairs(sel, "p", "cn_future"), "rb2605")
	if chain := sel.Contracts()[0].Chain; len(chain) != 2 || chain[0].Symbol != "rb2605" || chain[1].Symbol != "rb2610" {
		t.Fatalf("chain at day 120 = %+v", chain)
	}
	if len(env.fut.calls) != 0 {
		t.Fatalf("a back-test asked the venue: %v", env.fut.calls)
	}
	// no bars at all: the nearest unexpired contract
	env.bars.bars = map[string][]*banexg.Kline{}
	if sel, err = env.refresh(250); err != nil {
		t.Fatal(err)
	}
	wantSet(t, "without bars", entryPairs(sel, "p", "cn_future"), "rb2610")
	// everything expired
	if _, err = env.refresh(400); err == nil || !strings.Contains(err.Short(), "has no dominant contract") {
		t.Fatalf("expired chain = %v", err)
	}
}

// A registered producer is selected by name with `producer:`, gets the market and the time, and is scoped to
// the market's data venue.
func TestUniverseCustomProducerRegistry(t *testing.T) {
	var got []string
	t.Cleanup(func() { UnregisterProducer("test-pick-by-day") })
	MustRegisterProducer("test-pick-by-day", func(args map[string]any) (Producer, *errs.Error) {
		return producerFunc(func(deps *FilterContext, timeMS int64) (*Production, *errs.Error) {
			got = append(got, deps.Market.Label+"@"+exgvenue.VenueID(deps.Exchange))
			symbols := []string{"AAPL", "MSFT"}
			if timeMS >= 50*refDay {
				symbols = []string{"NVDA"}
			}
			if limit, ok := args["limit"].(int); ok && limit < len(symbols) {
				symbols = symbols[:limit]
			}
			return &Production{Symbols: symbols}, nil
		}), nil
	})
	env := newUniEnv(t)
	env.cfg.Markets["us_stock"].Universe = &config.UniverseConfig{Producer: "test-pick-by-day", Args: map[string]interface{}{"limit": 1}}
	env.cfg.Policies = []*config.RunPolicyConfig{{Name: "p", Markets: []string{"us_stock"}}}
	for day, want := range map[int64]string{10: "AAPL", 60: "NVDA"} {
		sel, err := env.refresh(day)
		if err != nil {
			t.Fatal(err)
		}
		wantSet(t, "custom producer", entryPairs(sel, "p", "us_stock"), want)
	}
	if !slices.Equal(got, []string{"us_stock@feed", "us_stock@feed"}) {
		t.Fatalf("producer scopes = %v", got)
	}
	// an unknown producer is a config error; a pair filter that cannot produce is refused
	for _, name := range []string{"no-such-producer", "AgeFilter"} {
		env.cfg.Markets["us_stock"].Universe = &config.UniverseConfig{Producer: name}
		if _, err := env.refresh(10); err == nil || err.Code != core.ErrBadConfig {
			t.Fatalf("producer %s = %v, want a config error", name, err)
		}
	}
	// a registered pair filter that can produce is usable as a producer: MembershipFilter with its own args
	env.cfg.Markets["us_stock"].Universe = &config.UniverseConfig{Producer: "MembershipFilter", Args: map[string]interface{}{"include": []string{refdata.IndexGroup("X")}}}
	env.refs.SetMembership(refdata.NewMembershipIndex([]*refdata.Membership{{Group: refdata.IndexGroup("X"), Sid: env.sid("TSLA"), StartMS: refDay}}))
	sel, err := env.refresh(10)
	if err != nil {
		t.Fatal(err)
	}
	wantSet(t, "membership as a producer", entryPairs(sel, "p", "us_stock"), "TSLA")
}

type producerFunc func(deps *FilterContext, timeMS int64) (*Production, *errs.Error)

func (f producerFunc) GetName() string { return "test" }
func (f producerFunc) Produce(deps *FilterContext, timeMS int64) (*Production, *errs.Error) {
	return f(deps, timeMS)
}

func (e *uniEnv) sid(symbol string) int32 {
	e.t.Helper()
	ins, err := e.catalog.Resolve(symbol)
	if err != nil {
		e.t.Fatal(err)
	}
	return ins.ID
}

// The turnover ranking reads the column of the bar family: crypto stores `quote`, stocks and futures `amount`,
// forex has no turnover column and is valued as close * volume. The test builds the bars through the family's own
// row conversion so a column rename in the family table breaks it.
func TestTopByUsesTheTurnoverColumnOfEachBarFamily(t *testing.T) {
	bar := func(fam *orm.BarFamily, values map[string]any) *banexg.Kline {
		k, err := fam.Kline(refDay, values)
		if err != nil {
			t.Fatal(err)
		}
		return &k
	}
	type item struct {
		asset, kind, turnoverColumn string
		turnover, volume, price     float64
		wantAmount, wantVolume      float64
	}
	for _, c := range []item{
		{banexg.AssetCrypto, orm.KindPerp, "quote", 5_000, 10, 100, 5_000, 10},
		{banexg.AssetStock, orm.KindSpot, orm.FieldAmount, 7_000, 10, 100, 7_000, 10},
		{banexg.AssetFuture, orm.KindFuture, orm.FieldAmount, 9_000, 10, 100, 9_000, 10},
		{banexg.AssetForex, orm.KindSpot, "", 0, 10, 2, 20, 10}, // no turnover column: close * volume
	} {
		fam := orm.BarFamilyFor(c.asset, c.kind)
		if fam == nil {
			t.Fatalf("no bar family for %s/%s", c.asset, c.kind)
		}
		values := map[string]any{"open": c.price, "high": c.price, "low": c.price, "close": c.price, "volume": c.volume}
		if c.turnoverColumn != "" {
			if _, ok := fam.Field(c.turnoverColumn); !ok {
				t.Fatalf("family %s has no column %s", fam.Name, c.turnoverColumn)
			}
			values[c.turnoverColumn] = c.turnover
		}
		k := bar(fam, values)
		for _, topBy := range []string{config.TopByAmount, config.TopByQuote} {
			if got := barValue(topBy, k); got != c.wantAmount {
				t.Errorf("%s: top_by %s = %v, want %v", fam.Name, topBy, got, c.wantAmount)
			}
		}
		if got := barValue(config.TopByVolume, k); got != c.wantVolume {
			t.Errorf("%s: top_by volume = %v, want %v", fam.Name, got, c.wantVolume)
		}
		if got := barValue("", k); got != c.price*c.volume {
			t.Errorf("%s: default ranking = %v, want close * volume %v", fam.Name, got, c.price*c.volume)
		}
	}
	// a stored turnover of zero (a venue that does not report it) falls back to close * volume
	if got := barValue(config.TopByAmount, &banexg.Kline{Close: 3, Volume: 4}); got != 12 {
		t.Fatalf("bar without turnover = %v, want 12", got)
	}
}

// min_value and the ranking are in the base currency: a market quoted in another currency is converted with the
// FX rate as of the refresh time; a missing rate is an error, never 1.
func TestTopByConvertsToTheBaseCurrency(t *testing.T) {
	hk := &lookupVenue{newPairVenue("hkfeed", "",
		&banexg.Market{Symbol: "0700", Base: "0700", Quote: "HKD", Settle: "HKD", ExgReal: "XHKG", Type: banexg.MarketSpot, Asset: banexg.AssetStock,
			Spot: true, Active: true, Precision: pairPrecision(100, 0.2), Stock: &banexg.StockSpec{LotSize: 100}},
		&banexg.Market{Symbol: "0005", Base: "0005", Quote: "HKD", Settle: "HKD", ExgReal: "XHKG", Type: banexg.MarketSpot, Asset: banexg.AssetStock,
			Spot: true, Active: true, Precision: pairPrecision(400, 0.1), Stock: &banexg.StockSpec{LotSize: 400}})}
	us := &lookupVenue{newPairVenue("usfeed", "", sharePair("AAPL", "XNAS", 0.01))}
	markets := &exgmarket.Markets{}
	hkMarket := markets.AddMarket(&exgmarket.MarketCtx{Label: "hk_stock", Assets: []string{banexg.AssetStock}, Quotes: []string{"HKD"}}, hk, hk)
	markets.AddMarket(&exgmarket.MarketCtx{Label: "us_stock", Assets: []string{banexg.AssetStock}, Quotes: []string{"USD"}}, us, us)
	catalog := syncedCatalog(t, markets)
	bars := &fakeBars{bars: map[string][]*banexg.Kline{
		"0700": dailyBars(30, 5, 80_000, 10, 400), // 80k HKD = 10k USD at 0.125
		"0005": dailyBars(30, 5, 40_000, 10, 60),  // 40k HKD = 5k USD
		"AAPL": dailyBars(30, 5, 7_000, 10, 100),
	}}
	cfg := &config.Config{BaseCurrency: "USD", StakeAmount: 1000, PairMgr: &config.PairMgrConfig{}}
	rates := map[string]float64{"HKD/USD": 0.125}
	deps := &FilterContext{
		Env:      &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Symbols: catalog, Markets: markets, Config: config.WrapSpec(cfg, "")},
		LoadBars: bars.load,
		FX:       func(from, to string, _ int64) (float64, bool) { r, ok := rates[from+"/"+to]; return r, ok }}
	scoped := deps.forMarket(hkMarket)
	rank := &VolumePairFilter{BaseFilter: BaseFilter{Name: "t", AllowEmpty: true}, TopBy: config.TopByAmount, BackPeriod: "3d", MinValue: 6_000}
	got, err := rank.Apply(scoped, []string{"0700", "0005"}, 30*refDay)
	wantPairs(t, "HK shares above 6000 USD", got, err, "0700")
	rank.MinValue = 4_000
	got, err = rank.Apply(scoped, []string{"0005", "0700"}, 30*refDay)
	wantPairs(t, "HK shares above 4000 USD, ranked", got, err, "0700", "0005")
	// the lookback is 3 trading days = 3 daily bars
	if last := bars.calls[len(bars.calls)-1]; last != "1dx3" {
		t.Fatalf("bars requested = %v, want 3 daily bars", bars.calls)
	}
	// without a rate the ranking fails loudly
	delete(rates, "HKD/USD")
	if _, err = rank.Apply(scoped, []string{"0005", "0700"}, 30*refDay); err == nil || !strings.Contains(err.Short(), "fx_unavailable") {
		t.Fatalf("missing rate = %v, want fx_unavailable", err)
	}
	// a volume ranking counts units: no conversion, no rate needed
	rank.TopBy, rank.MinValue = config.TopByVolume, 0
	if got, err = rank.Apply(scoped, []string{"0005", "0700"}, 30*refDay); err != nil || len(got) != 2 {
		t.Fatalf("volume ranking = %v, %v", got, err)
	}
	// the legacy ranking (no top_by) keeps comparing amounts as they are when the rate is unknown
	rank.TopBy = ""
	if _, err = rank.Apply(scoped, []string{"0005", "0700"}, 30*refDay); err != nil {
		t.Fatalf("legacy ranking without a rate = %v", err)
	}
}

func TestBackPeriodIsCountedInTheMarketsTradingTime(t *testing.T) {
	env := newUniEnv(t)
	around := env.deps.forMarket(env.crypto)
	stock := env.deps.forMarket(env.stocks)
	stock.Market.AddCalendar("XNAS")
	for _, c := range []struct {
		deps   *FilterContext
		period string
		tf     string
		num    int
		err    string
	}{
		{around, "", "1d", 1, ""},
		{around, "20d", "1d", 20, ""},
		{around, "4h", "1h", 4, ""},
		{around, "1w", "1d", 7, ""}, // 24x7: a week is seven days
		{stock, "20d", "1d", 20, ""},
		{stock, "4h", "1h", 4, ""},
		{stock, "1w", "", 0, "back_period \"1w\" is ambiguous on market us_stock, which has a trading calendar: count trading days (e.g. 7d)"},
		{stock, "2M", "", 0, "ambiguous on market us_stock"},
		{stock, "banana", "", 0, "bad back_period"},
	} {
		tf, num, err := c.deps.lookback(c.period)
		if c.err != "" {
			if err == nil || !strings.Contains(err.Short(), c.err) {
				t.Errorf("lookback(%q) on %s = %v, want %q", c.period, c.deps.Market.Label, err, c.err)
			}
			continue
		}
		if err != nil || tf != c.tf || num != c.num {
			t.Errorf("lookback(%q) on %s = %s x %d, %v; want %s x %d", c.period, c.deps.Market.Label, tf, num, err, c.tf, c.num)
		}
	}
	if around.priceTimeframe() != "1h" || stock.priceTimeframe() != "1d" {
		t.Fatalf("price timeframes = %s / %s", around.priceTimeframe(), stock.priceTimeframe())
	}
}

// Ranking without an index or list: the universe is every instrument the market lists, ranked from stored bars.
func TestUniverseListedMarketRankedByTurnover(t *testing.T) {
	env := newUniEnv(t)
	env.cfg.PairMgr = &config.PairMgrConfig{}
	env.bars.bars["AAPL"] = dailyBars(30, 10, 1_000, 10, 100)
	env.bars.bars["MSFT"] = dailyBars(30, 10, 4_000, 10, 100)
	env.bars.bars["NVDA"] = dailyBars(30, 10, 9_000, 10, 100)
	env.bars.bars["TSLA"] = dailyBars(30, 10, 6_000, 10, 100)
	env.cfg.Policies = []*config.RunPolicyConfig{{Name: "p", Markets: []string{"us_stock"}}}
	env.cfg.Markets["us_stock"].Universe = &config.UniverseConfig{TopBy: config.TopByQuote, Max: 3, MinValue: 2_000, BackPeriod: "5d",
		Filters: []*config.CommonPairFilter{{Name: "BlockFilter", Items: map[string]interface{}{"pairs": []string{"NVDA"}}}}}
	sel, err := env.refresh(30)
	if err != nil {
		t.Fatal(err)
	}
	// ranked NVDA > TSLA > MSFT > AAPL, cut at min_value 2000 and max 3, then the filter chain drops NVDA
	wantSet(t, "ranked", entryPairs(sel, "p", "us_stock"), "TSLA", "MSFT")
}

// The top-level pairs serve every policy: each policy keeps the ones of its own markets, and a name that no market
// of the runtime lists is still an error.
func TestSelectionRootPairsAreScopedPerPolicy(t *testing.T) {
	env := newUniEnv(t)
	env.cfg.Pairs = []string{"ETH/USDT:USDT", "AAPL", "MSFT"}
	env.cfg.Policies = []*config.RunPolicyConfig{
		{Name: "perps", Markets: []string{"crypto"}},
		{Name: "shares", Markets: []string{"us_stock"}},
	}
	sel, err := env.refresh(30)
	if err != nil {
		t.Fatal(err)
	}
	wantSet(t, "perps", entryPairs(sel, "perps", "crypto"), "ETH/USDT:USDT")
	wantSet(t, "shares", entryPairs(sel, "shares", "us_stock"), "AAPL", "MSFT")
	env.cfg.Pairs = append(env.cfg.Pairs, "NOPE")
	if _, err = env.refresh(30); err == nil || !strings.Contains(err.Short(), "NOPE is not an instrument of markets") {
		t.Fatalf("a name no market lists = %v", err)
	}
}

// A market that holds a continuous instrument of the product (Instrument.Combined) yields it in main mode: the
// strategy runs on rb888 and its orders go to the contract in effect. The dominant contract still names the
// contract of the day. Chain mode lists the dated contracts only, never the continuous instrument.
func TestUniverseFutureMainYieldsTheContinuousInstrument(t *testing.T) {
	cont := rbContract("rb888", 0, 0)
	cont.Combined = true
	env := newUniEnvWith(t, cont)
	env.cfg.Markets["cn_future"].Universe = &config.UniverseConfig{Future: &config.FutureUniverseConfig{Product: "rb", Mode: "main"}}
	env.cfg.Policies = []*config.RunPolicyConfig{{Name: "main", Markets: []string{"cn_future"}}}
	env.bars.bars["rb2601"] = dailyBars(50, 5, 8_000, 10, 100)
	sel, ferr := env.refresh(50)
	if ferr != nil {
		t.Fatal(ferr)
	}
	wantSet(t, "main mode", entryPairs(sel, "main", "cn_future"), "rb888")
	set := sel.Contracts()[0]
	if set.Continuous != "rb888" || set.Main != "rb2601" {
		t.Fatalf("contract set: continuous=%q main=%q", set.Continuous, set.Main)
	}
	for _, item := range set.Chain {
		if item.Symbol == "rb888" {
			t.Fatalf("the continuous instrument is not a dated contract: %+v", set.Chain)
		}
	}
	env.cfg.Markets["cn_future"].Universe = &config.UniverseConfig{Future: &config.FutureUniverseConfig{Product: "rb", Mode: "chain", Depth: 2}}
	sel, ferr = env.refresh(50)
	if ferr != nil {
		t.Fatal(ferr)
	}
	if got := entryPairs(sel, "main", "cn_future"); slices.Contains(got, "rb888") || len(got) != 2 {
		t.Fatalf("chain mode = %v", got)
	}
}
