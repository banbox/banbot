package runtime

import (
	"context"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/venue"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// fakeVenue is a venue session with a fixed market table, the way a banexg adapter exposes one: LoadMarkets
// fills the adapter-owned market store and GetCurMarkets is the part of the session's market type. It parses
// its own symbols (PriceSymbolParts) and counts what it is asked. Any other exchange call panics (nil interface).
type fakeVenue struct {
	banexg.Venue
	info  *banexg.ExgInfo
	base  *banexg.Exchange
	table banexg.MarketMap

	mu     sync.Mutex
	parsed []string
	orders int
	closed int
}

func newFakeVenue(id, marketType string, markets ...*banexg.Market) *fakeVenue {
	v := &fakeVenue{info: &banexg.ExgInfo{ID: id, MarketType: marketType}, table: banexg.MarketMap{}}
	v.base = &banexg.Exchange{ExgInfo: v.info}
	for _, m := range markets {
		v.table[m.Symbol] = m
	}
	return v
}

func (v *fakeVenue) Info() *banexg.ExgInfo    { return v.info }
func (v *fakeVenue) GetExg() *banexg.Exchange { return v.base }
func (v *fakeVenue) GetNetDisable() bool      { return false }
func (v *fakeVenue) SetNetDisable(bool)       {}
func (v *fakeVenue) IsContract(marketType string) bool {
	return marketType == banexg.MarketLinear || marketType == banexg.MarketInverse
}

func (v *fakeVenue) Close() *errs.Error {
	v.mu.Lock()
	v.closed++
	v.mu.Unlock()
	return nil
}

func (v *fakeVenue) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	v.base.MarketsLock.Lock()
	v.base.Markets = v.table
	v.base.MarketsLock.Unlock()
	return v.table, nil
}

func (v *fakeVenue) GetCurMarkets() banexg.MarketMap {
	res := make(banexg.MarketMap, len(v.table))
	for symbol, m := range v.table {
		if v.info.MarketType == "" || m.Type == v.info.MarketType {
			res[symbol] = m
		}
	}
	return res
}

func (v *fakeVenue) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	if m := v.table[symbol]; m != nil {
		return m, nil
	}
	return nil, errs.NewMsg(errs.CodeSymbolInvalid, "%s is not listed by %s", symbol, v.info.ID)
}

func (v *fakeVenue) MapMarket(rawID string, _ int) (*banexg.Market, *errs.Error) {
	return v.GetMarket(rawID)
}

// PriceSymbolParts is the venue's own reading of one of its symbols.
func (v *fakeVenue) PriceSymbolParts(symbol string) ([4]string, *errs.Error) {
	v.mu.Lock()
	v.parsed = append(v.parsed, symbol)
	v.mu.Unlock()
	m := v.table[symbol]
	if m == nil {
		return [4]string{}, errs.NewMsg(errs.CodeSymbolInvalid, "%s is not a symbol of %s", symbol, v.info.ID)
	}
	return [4]string{m.Base, m.Quote, m.Settle, ""}, nil
}

func (v *fakeVenue) CreateOrder(symbol, _, _ string, _, _ float64, _ map[string]interface{}) (*banexg.Order, *errs.Error) {
	v.mu.Lock()
	v.orders++
	v.mu.Unlock()
	return &banexg.Order{ID: "ack", Symbol: symbol}, nil
}

func fakePrecision(amount, price float64) *banexg.Precision {
	return &banexg.Precision{Amount: amount, Price: price, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize}
}

func fakePerp(symbol, base, quote string) *banexg.Market {
	m := &banexg.Market{Symbol: symbol, Base: base, Quote: quote, Settle: quote, Type: banexg.MarketLinear, Swap: true,
		Contract: true, Linear: true, Active: true, ContractSize: 1, Taker: 0.0005, Maker: 0.0002, Product: base,
		Created: 1567965300000, Precision: fakePrecision(0.001, 0.1)}
	m.Limits.Amount.Min, m.Limits.Leverage.Max = 0.001, 125
	return m
}

// fakeStock is a share as a venue reports it: symbol in the venue's own shape, mic = the listing exchange.
func fakeStock(symbol, base, quote, mic string, tick float64) *banexg.Market {
	return &banexg.Market{Symbol: symbol, Base: base, Quote: quote, Settle: quote, ExgReal: mic, Type: banexg.MarketSpot,
		Asset: banexg.AssetStock, Spot: true, Active: true, Precision: fakePrecision(1, tick),
		Stock: &banexg.StockSpec{LotSize: 1}}
}

// fakeVenueFactory is an exgmarket.MarketOptions.New that hands out prepared venues by id and records every call.
type fakeVenueFactory struct {
	venues  map[string]*fakeVenue
	calls   []string
	options []map[string]interface{}
}

func (f *fakeVenueFactory) New(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
	f.calls = append(f.calls, name)
	f.options = append(f.options, options)
	venue := f.venues[name]
	if venue == nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "unknown test venue %s", name)
	}
	return venue, nil
}

// multiMarketFixture is a runtime with three markets on four fake venues:
//   - crypto:   perps on fxc (data and orders on one venue), symbols "BASE/QUOTE:SETTLE";
//   - us_stock: shares whose data vendor (fxfeed) differs from the broker (fxbrk), plain tickers;
//   - cn_stock: research only, data from fxcn, symbols "CODE.SH".
type multiMarketFixture struct {
	cfg                      *config.Config
	factory                  *fakeVenueFactory
	crypto, feed, broker, cn *fakeVenue
	markets                  *exgmarket.Markets
	process                  *Process
	rt                       *Runtime
}

func multiMarketConfig() *config.Config {
	return &config.Config{
		BaseCurrency: "USDT",
		Markets: map[string]*config.MarketConfig{
			"crypto":   {Venue: "fxc", Type: banexg.MarketLinear, Profile: "crypto", Quote: []string{"USDT"}},
			"us_stock": {Data: "fxfeed", Broker: "fxbrk", Profile: "us_stock", Asset: []string{banexg.AssetStock}, Quote: []string{"USD"}},
			"cn_stock": {Data: "fxcn", Profile: "cn_stock", Asset: []string{banexg.AssetStock}, Quote: []string{"CNY"}},
		},
	}
}

func newMultiMarketFixture(t *testing.T, mod func(*config.Config, *Options)) *multiMarketFixture {
	t.Helper()
	f := &multiMarketFixture{
		cfg:    multiMarketConfig(),
		crypto: newFakeVenue("fxc", banexg.MarketLinear, fakePerp("BTC/USDT:USDT", "BTC", "USDT"), fakePerp("ETH/USDT:USDT", "ETH", "USDT")),
		// the vendor quotes a finer tick than the broker and lists one share the broker lacks
		feed:    newFakeVenue("fxfeed", "", fakeStock("AAPL", "AAPL", "USD", "XNAS", 0.0001), fakeStock("NVDA", "NVDA", "USD", "XNAS", 0.0001)),
		broker:  newFakeVenue("fxbrk", "", fakeStock("AAPL", "AAPL", "USD", "XNAS", 0.01), fakeStock("MSFT", "MSFT", "USD", "XNAS", 0.01)),
		cn:      newFakeVenue("fxcn", "", fakeStock("600000.SH", "600000", "CNY", "XSHG", 0.01)),
		process: NewProcess(),
	}
	f.factory = &fakeVenueFactory{venues: map[string]*fakeVenue{"fxc": f.crypto, "fxfeed": f.feed, "fxbrk": f.broker, "fxcn": f.cn}}
	opts := Options{Config: f.cfg}
	if mod != nil {
		mod(f.cfg, &opts)
	}
	markets, err := exgmarket.NewMarkets(f.cfg, exgmarket.MarketOptions{New: f.factory.New})
	if err != nil {
		t.Fatal(err)
	}
	f.markets = markets
	opts.Markets = markets
	t.Cleanup(func() {
		f.process.Close()
		markets.Close()
	})
	rt, rtErr := f.process.NewRuntime(opts)
	if rtErr != nil {
		t.Fatal(rtErr)
	}
	f.rt = rt
	return f
}

func (f *multiMarketFixture) sync(t *testing.T) []*catalog.MarketSyncReport {
	t.Helper()
	reports, err := f.rt.SyncMarkets(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return reports
}

func (f *multiMarketFixture) instrument(t *testing.T, symbol string) *orm.Instrument {
	t.Helper()
	ins, err := f.rt.Symbols.Resolve(symbol)
	if err != nil || ins == nil {
		t.Fatalf("resolve %s: %+v, %v", symbol, ins, err)
	}
	return ins
}

// A configuration with several markets yields one runtime that holds all of them: the same set reaches the
// core state (plain identities, label order), the biz and data dependencies and the instrument catalog.
func TestRuntimeHoldsEveryConfiguredMarket(t *testing.T) {
	f := newMultiMarketFixture(t, nil)
	rt := f.rt
	if rt.Markets != f.markets || rt.Markets.Len() != 3 {
		t.Fatalf("runtime markets = %v, want the 3 configured ones", rt.Markets.Labels())
	}
	want := []core.MarketRef{
		{Label: "cn_stock", Profile: "cn_stock", DataVenue: "fxcn"},
		{Label: "crypto", Profile: "crypto", DataVenue: "fxc", TradeVenue: "fxc", Type: banexg.MarketLinear},
		{Label: "us_stock", Profile: "us_stock", DataVenue: "fxfeed", TradeVenue: "fxbrk"},
	}
	if got := rt.Core.MarketRefs(); !slices.Equal(got, want) {
		t.Fatalf("core market refs = %+v, want %+v", got, want)
	}
	if got := rt.Core.MarketLabels(); !slices.Equal(got, []string{"cn_stock", "crypto", "us_stock"}) {
		t.Fatalf("core market labels = %v", got)
	}
	if ref, ok := rt.Core.MarketRef("us_stock"); !ok || ref != want[2] {
		t.Fatalf("core market ref us_stock = %+v, %v", ref, ok)
	}
	if rt.BizDeps().Markets != rt.Markets || rt.DataDeps().Markets != rt.Markets {
		t.Fatal("biz or data dependencies do not carry the runtime's markets")
	}
	if rt.Symbols.Markets() != rt.Markets {
		t.Fatal("the instrument catalog is not bound to the runtime's markets")
	}
	// one session per venue, created once
	slices.Sort(f.factory.calls)
	if !slices.Equal(f.factory.calls, []string{"fxbrk", "fxc", "fxcn", "fxfeed"}) || len(rt.Markets.Venues()) != 4 {
		t.Fatalf("venue sessions = %v / %d", f.factory.calls, len(rt.Markets.Venues()))
	}
	// the runtime borrows the sessions: closing it leaves them open for their owner
	rt.Close()
	rt.Join()
	for _, venue := range []*fakeVenue{f.crypto, f.feed, f.broker, f.cn} {
		if venue.closed != 0 {
			t.Fatalf("runtime close closed venue %s it does not own", venue.info.ID)
		}
	}
}

// Two markets that name the same venue with the same options and market type share ONE adapter session.
func TestRuntimeMarketsShareOneVenueSession(t *testing.T) {
	venue := newFakeVenue("fxc", banexg.MarketLinear, fakePerp("BTC/USDT:USDT", "BTC", "USDT"), fakePerp("BTC/USDC:USDC", "BTC", "USDC"))
	factory := &fakeVenueFactory{venues: map[string]*fakeVenue{"fxc": venue}}
	cfg := &config.Config{BaseCurrency: "USDT", Markets: map[string]*config.MarketConfig{
		"usdc": {Venue: "fxc", Type: banexg.MarketLinear, Profile: "crypto", Quote: []string{"USDC"}},
		"usdt": {Venue: "fxc", Type: banexg.MarketLinear, Profile: "crypto", Quote: []string{"USDT"}},
	}}
	markets, mErr := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{New: factory.New})
	if mErr != nil {
		t.Fatal(mErr)
	}
	process := NewProcess()
	t.Cleanup(func() { process.Close(); markets.Close() })
	rt, err := process.NewRuntime(Options{Config: cfg, Markets: markets})
	if err != nil {
		t.Fatal(err)
	}
	if len(factory.calls) != 1 {
		t.Fatalf("venue factory calls = %v, want one session for both markets", factory.calls)
	}
	usdc, usdt := rt.Markets.Get("usdc"), rt.Markets.Get("usdt")
	if rt.Markets.Len() != 2 || len(rt.Markets.Venues()) != 1 || usdc.Data != usdt.Data || usdc.Trade != usdt.Trade || usdc.Data != usdc.Trade {
		t.Fatalf("markets do not share the session: venues=%d", len(rt.Markets.Venues()))
	}
	if exgvenue.Underlying(usdc.DataExchange()) != any(venue) || usdc.DataExchange() != usdt.DataExchange() {
		t.Fatal("the shared session is not the adapter the factory created")
	}
	if _, syncErr := rt.SyncMarkets(context.Background()); syncErr != nil {
		t.Fatal(syncErr)
	}
	// the instrument filter, not the session, tells the two markets apart
	for symbol, label := range map[string]string{"BTC/USDC:USDC": "usdc", "BTC/USDT:USDT": "usdt"} {
		ins, resolveErr := rt.Symbols.Resolve(symbol)
		if resolveErr != nil {
			t.Fatal(resolveErr)
		}
		if market := rt.MarketOf(ins); market == nil || market.Label != label {
			t.Fatalf("market of %s = %+v, want %s", symbol, market, label)
		}
	}
}

// A market whose data vendor differs from its broker: an instrument both list is ONE instrument (one sid) that
// reads data from the vendor and trades on the broker.
func TestRuntimeSyncMarketsJoinsDataVenueAndBrokerOnOneSID(t *testing.T) {
	f := newMultiMarketFixture(t, nil)
	reports := f.sync(t)
	if len(reports) != 4 {
		t.Fatalf("sync reports = %d, want cn_stock/data, crypto/data, us_stock/data, us_stock/broker", len(reports))
	}
	aapl := f.instrument(t, "AAPL")
	byFeed, byBroker := f.rt.Symbols.ByAlias("fxfeed", "AAPL"), f.rt.Symbols.ByAlias("fxbrk", "AAPL")
	if byFeed == nil || byBroker == nil || byFeed.ID != aapl.ID || byBroker.ID != aapl.ID {
		t.Fatalf("AAPL of the data venue and of the broker are not one sid: resolve=%d feed=%+v broker=%+v", aapl.ID, byFeed, byBroker)
	}
	market := f.rt.MarketOf(aapl)
	if market == nil || market.Label != "us_stock" {
		t.Fatalf("market of AAPL = %+v", market)
	}
	stocks := 0
	for _, ins := range f.rt.Symbols.ListMarket(market) {
		if ins.Symbol == "AAPL" {
			stocks++
		}
	}
	if stocks != 1 {
		t.Fatalf("AAPL is registered %d times in us_stock, want once", stocks)
	}
	if exgvenue.Underlying(market.DataExchange()) != any(f.feed) {
		t.Fatalf("data venue of AAPL = %s, want the data vendor", exgvenue.VenueID(market.DataExchange()))
	}
	trade, tradeErr := market.TradeExchange()
	if tradeErr != nil || exgvenue.Underlying(trade) != any(f.broker) {
		t.Fatalf("trading venue of AAPL = %s (%v), want the broker", exgvenue.VenueID(trade), tradeErr)
	}
	// the broker is the rule authority of the market: its tick replaces the vendor's on the shared sid
	if aapl.Tick != 0.01 {
		t.Fatalf("AAPL tick = %v, want the broker's 0.01", aapl.Tick)
	}
	// the catalog routes by instrument the same way
	if data, err := f.rt.Symbols.DataExchange(aapl); err != nil || exgvenue.Underlying(data) != any(f.feed) {
		t.Fatalf("catalog data exchange of AAPL: %v", err)
	}
	if broker, err := f.rt.Symbols.TradeExchange(aapl); err != nil || exgvenue.Underlying(broker) != any(f.broker) {
		t.Fatalf("catalog trade exchange of AAPL: %v", err)
	}
	// an instrument of another market keeps its own venue
	btc := f.instrument(t, "BTC/USDT:USDT")
	if m := f.rt.MarketOf(btc); m == nil || m.Label != "crypto" || exgvenue.Underlying(m.DataExchange()) != any(f.crypto) {
		t.Fatalf("market of BTC/USDT:USDT = %+v", m)
	}
	if btc.ID == aapl.ID {
		t.Fatal("instruments of two markets share a sid")
	}
}

// SyncMarkets completes the configuration snapshot: names as written (`BTC`) become canonical symbols of the
// market that lists them, and the active pairs are re-published.
func TestRuntimeSyncMarketsResolvesConfiguredPairNames(t *testing.T) {
	f := newMultiMarketFixture(t, func(cfg *config.Config, _ *Options) {
		cfg.Pairs = []string{"BTC", "AAPL", "600000.SH"}
		cfg.Policies = []*config.RunPolicyConfig{{Name: "fixture", Markets: []string{"crypto"}, Pairs: []string{"ETH"}}}
	})
	// the catalog is empty before the sync: the names as written cannot be published yet
	if got := f.rt.Core.AdmissionPairs(); len(got) != 0 {
		t.Fatalf("pairs before the sync = %v, want none", got)
	}
	f.sync(t)
	want := []string{"BTC/USDT:USDT", "AAPL", "600000.SH"}
	if got := f.rt.Config.View().Pairs; !slices.Equal(got, want) {
		t.Fatalf("configured pairs after the sync = %v, want %v", got, want)
	}
	var wantSids []int32
	for _, pair := range want {
		wantSids = append(wantSids, f.instrument(t, pair).ID)
	}
	if got := f.rt.Core.AdmissionPairs(); !slices.Equal(got, wantSids) {
		t.Fatalf("published pairs after the sync = %v, want %v", got, wantSids)
	}
	for _, sid := range wantSids {
		if !f.rt.Core.PairEnabled(sid) {
			t.Fatalf("instrument %d is not enabled after the sync", sid)
		}
	}
	if f.rt.Core.PairEnabled(f.instrument(t, "ETH/USDT:USDT").ID) {
		t.Fatal("an instrument outside the configured pairs is enabled")
	}
	if got := f.rt.Config.View().Policies[0].Pairs; !slices.Equal(got, []string{"ETH/USDT:USDT"}) {
		t.Fatalf("policy pairs after the sync = %v", got)
	}
	// the caller's configuration is not the snapshot
	if !slices.Equal(f.cfg.Pairs, []string{"BTC", "AAPL", "600000.SH"}) {
		t.Fatalf("the caller's configuration was rewritten: %v", f.cfg.Pairs)
	}
}

func TestRuntimeSyncMarketsRejectsNameNoMarketLists(t *testing.T) {
	f := newMultiMarketFixture(t, func(cfg *config.Config, _ *Options) {
		cfg.Pairs = []string{"BTC", "DOGE"}
	})
	_, err := f.rt.SyncMarkets(context.Background())
	if err == nil || err.Code != core.ErrInvalidSymbol ||
		err.Message() != "DOGE is not an instrument of markets cn_stock, crypto, us_stock" {
		t.Fatalf("unknown pair error = %v", err)
	}

	// a policy's names resolve in the policy's markets only
	scoped := newMultiMarketFixture(t, func(cfg *config.Config, _ *Options) {
		cfg.Policies = []*config.RunPolicyConfig{{Name: "fixture", Markets: []string{"crypto"}, Pairs: []string{"AAPL"}}}
	})
	_, err = scoped.rt.SyncMarkets(context.Background())
	if err == nil || err.Code != core.ErrInvalidSymbol ||
		err.Message() != "run_policy fixture: [InvalidSymbol] AAPL is not an instrument of market crypto (venue fxc)" {
		t.Fatalf("pair outside the policy's markets: err = %v", err)
	}
}

// The rule set of an instrument is resolved with the profile of its market.
func TestRuntimeRuleSetUsesTheProfileOfTheInstrumentMarket(t *testing.T) {
	f := newMultiMarketFixture(t, nil)
	f.sync(t)
	type want struct {
		profile   string
		lockDays  int
		shortSell bool
	}
	for symbol, w := range map[string]want{
		"BTC/USDT:USDT": {"crypto", 0, true},    // perps can be sold short, no sell lock
		"AAPL":          {"us_stock", 0, false}, // cash account, T+0
		"600000.SH":     {"cn_stock", 1, false}, // T+1
	} {
		ins := f.instrument(t, symbol)
		rules, err := f.rt.Symbols.RuleSet(ins.ID)
		if err != nil {
			t.Fatalf("rule set of %s: %v", symbol, err)
		}
		if rules.Profile() != w.profile || rules.SellLockDays() != w.lockDays || rules.ShortAllowed() != w.shortSell {
			t.Fatalf("rules of %s = profile %q, sell lock %d, short %t; want %+v", symbol, rules.Profile(), rules.SellLockDays(), rules.ShortAllowed(), w)
		}
		if market := f.rt.MarketOf(ins); market == nil || market.Profile != w.profile {
			t.Fatalf("market of %s = %+v, want profile %s", symbol, market, w.profile)
		}
	}
}

// The contract type a venue session is restricted to is the single `kind` of its market (formerly the root key
// `contract_type` / Options.ContractType); a spot market sets none.
func TestRuntimeMarketKindSelectsTheSessionContractType(t *testing.T) {
	perp, future, spot := newFakeVenue("fxperp", banexg.MarketLinear), newFakeVenue("fxfut", banexg.MarketLinear), newFakeVenue("fxspot", banexg.MarketSpot)
	factory := &fakeVenueFactory{venues: map[string]*fakeVenue{"fxperp": perp, "fxfut": future, "fxspot": spot}}
	cfg := &config.Config{BaseCurrency: "USDT", Markets: map[string]*config.MarketConfig{
		"a_perp":   {Venue: "fxperp", Type: banexg.MarketLinear, Profile: "crypto", Kind: []string{"perp"}},
		"b_future": {Venue: "fxfut", Type: banexg.MarketLinear, Profile: "crypto", Kind: []string{"future"}},
		"c_spot":   {Venue: "fxspot", Type: banexg.MarketSpot, Profile: "crypto"},
	}}
	markets, mErr := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{New: factory.New})
	if mErr != nil {
		t.Fatal(mErr)
	}
	process := NewProcess()
	t.Cleanup(func() { process.Close(); markets.Close() })
	rt, err := process.NewRuntime(Options{Config: cfg, Markets: markets})
	if err != nil {
		t.Fatal(err)
	}
	wantContract := map[string]any{"fxperp": banexg.MarketSwap, "fxfut": banexg.MarketFuture, "fxspot": nil}
	if len(factory.calls) != 3 {
		t.Fatalf("venue factory calls = %v", factory.calls)
	}
	for i, id := range factory.calls {
		if got := factory.options[i][banexg.OptContractType]; got != wantContract[id] {
			t.Fatalf("contract type option of %s = %v, want %v", id, got, wantContract[id])
		}
	}
	refs := rt.Core.MarketRefs()
	if len(refs) != 3 || refs[0].Type != banexg.MarketLinear || refs[1].Type != banexg.MarketLinear || refs[2].Type != banexg.MarketSpot {
		t.Fatalf("market refs = %+v", refs)
	}
	if !slices.Equal(rt.Markets.Get("a_perp").Kinds, []string{"perp"}) || len(rt.Markets.Get("c_spot").Kinds) != 0 {
		t.Fatal("the instrument filter of the markets lost its kinds")
	}
}

func legacyMarketOptions(t *testing.T) func(*config.Config, *Options) {
	return func(cfg *config.Config, opts *Options) {
		cfg.Env = core.RunEnvProd
		cfg.Accounts = map[string]*config.AccountConfig{"trade": {}}
		opts.Mode = core.RunModeLive
		opts.FencedExecution = &FencedExecutionOptions{VenueSessionIdentity: "fx:prod", SenderLeaseDir: filepath.Join(t.TempDir(), "leases")}
	}
}

// The legacy order sender fences every trading venue session of the runtime: each account owns a sender on the
// session of its own broker (accounts.<name>.venue) and on no other.
func TestFencedSenderFencesEveryTradingVenue(t *testing.T) {
	cfg := multiMarketConfig()
	delete(cfg.Markets, "cn_stock") // two markets, both with a broker
	crypto := newFakeVenue("fxc", banexg.MarketLinear, fakePerp("BTC/USDT:USDT", "BTC", "USDT"))
	feed := newFakeVenue("fxfeed", "", fakeStock("AAPL", "AAPL", "USD", "XNAS", 0.0001))
	broker := newFakeVenue("fxbrk", "", fakeStock("AAPL", "AAPL", "USD", "XNAS", 0.01))
	factory := &fakeVenueFactory{venues: map[string]*fakeVenue{"fxc": crypto, "fxfeed": feed, "fxbrk": broker}}
	build := func(identity string) (*Process, *Runtime, error) {
		opts := Options{Config: cfg}
		legacyMarketOptions(t)(cfg, &opts)
		cfg.Accounts = map[string]*config.AccountConfig{"trade": {Venue: "fxc"}, "stock": {Venue: "fxbrk"}}
		opts.FencedExecution.VenueSessionIdentity = identity
		markets, mErr := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{New: factory.New, Env: core.RunEnvProd, RealAccounts: true})
		if mErr != nil {
			t.Fatal(mErr)
		}
		if len(markets.TradeVenues()) != 2 {
			t.Fatalf("trading venues = %d, want 2", len(markets.TradeVenues()))
		}
		opts.Markets = markets
		process := NewProcess()
		t.Cleanup(func() { process.Close(); markets.Close() })
		rt, err := process.NewRuntime(opts)
		if err != nil {
			return process, nil, err
		}
		return process, rt, nil
	}
	// one explicit identity cannot name two venue sessions
	process, rt, err := build("fx:prod")
	if rt != nil || err == nil {
		t.Fatalf("one sender identity was accepted for two trading venues: %v", err)
	}
	assertNoLegacyResidue(t, process, crypto, broker)

	process, rt, err = build("")
	if err != nil {
		t.Fatalf("two trading venues were refused: %v", err)
	}
	defer func() { rt.Close(); rt.Join() }()
	process.sharedAccountMu.Lock()
	senders := len(process.fencedSenders)
	process.sharedAccountMu.Unlock()
	if senders != 2 {
		t.Fatalf("legacy senders = %d, want one per account on its own broker", senders)
	}
	for label, account := range map[string]string{"crypto": "trade", "us_stock": "stock"} {
		market := rt.Markets.Get(label)
		fenced, tradeErr := market.TradeExchange()
		if tradeErr != nil || !venue.IsFencedExchange(fenced) {
			t.Fatalf("market %s trades through an unfenced session: %v", label, tradeErr)
		}
		// the other account has no sender on this venue: the write is refused before it reaches the venue
		other := "trade"
		if account == "trade" {
			other = "stock"
		}
		if _, writeErr := fenced.(banexg.OrderTrader).CreateOrder("X", "market", "buy", 1, 0, map[string]any{banexg.ParamAccount: other}); writeErr == nil || writeErr.Code != errs.CodeParamInvalid {
			t.Fatalf("account %s wrote on the venue of market %s: %v", other, label, writeErr)
		}
	}
}

// Spot and linear markets of one venue are two trading sessions, and the accounts bound to them by `market_type`
// each own a sender on the session of their own type only (two senders, not four).
func TestFencedSenderSeparatesMarketTypesOfOneVenue(t *testing.T) {
	spot := newFakeVenue("fxc", banexg.MarketSpot, fakeStock("AAPL", "AAPL", "USD", "XNAS", 0.01))
	linear := newFakeVenue("fxc", banexg.MarketLinear, fakePerp("BTC/USDT:USDT", "BTC", "USDT"))
	byType := map[string]*fakeVenue{banexg.MarketSpot: spot, banexg.MarketLinear: linear}
	factory := func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
		marketType, _ := options[banexg.OptMarketType].(string)
		return byType[marketType], nil
	}
	cfg := &config.Config{Env: core.RunEnvProd, BaseCurrency: "USDT",
		Markets: map[string]*config.MarketConfig{
			"cash": {Venue: "fxc", Type: banexg.MarketSpot, Profile: "crypto"},
			"perp": {Venue: "fxc", Type: banexg.MarketLinear, Profile: "crypto"},
		},
		Accounts: map[string]*config.AccountConfig{"cash": {Venue: "fxc", MarketType: banexg.MarketSpot}, "fut": {Venue: "fxc", MarketType: banexg.MarketLinear}},
	}
	markets, mErr := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{New: factory, Env: core.RunEnvProd, RealAccounts: true})
	if mErr != nil {
		t.Fatal(mErr)
	}
	if len(markets.TradeVenues()) != 2 {
		t.Fatalf("trading sessions = %d, want 2", len(markets.TradeVenues()))
	}
	opts := Options{Config: cfg, Markets: markets, Mode: core.RunModeLive,
		FencedExecution: &FencedExecutionOptions{SenderLeaseDir: filepath.Join(t.TempDir(), "leases")}}
	process := NewProcess()
	t.Cleanup(func() { process.Close(); markets.Close() })
	rt, err := process.NewRuntime(opts)
	if err != nil {
		t.Fatalf("two sessions of one venue were refused: %v", err)
	}
	defer func() { rt.Close(); rt.Join() }()
	process.sharedAccountMu.Lock()
	senders := len(process.fencedSenders)
	process.sharedAccountMu.Unlock()
	if senders != 2 {
		t.Fatalf("senders = %d, want one per account on the session of its own market type", senders)
	}
	for label, other := range map[string]string{"cash": "fut", "perp": "cash"} {
		fenced, tradeErr := rt.Markets.Get(label).TradeExchange()
		if tradeErr != nil || !venue.IsFencedExchange(fenced) {
			t.Fatalf("market %s trades through an unfenced session: %v", label, tradeErr)
		}
		if _, writeErr := fenced.(banexg.OrderTrader).CreateOrder("X", "market", "buy", 1, 0, map[string]any{banexg.ParamAccount: other}); writeErr == nil || writeErr.Code != errs.CodeParamInvalid {
			t.Fatalf("account %s wrote on the session of market %s: %v", other, label, writeErr)
		}
	}
}

// A market without a broker cannot send orders: the legacy sender fails with the typed not-supported error.
func TestFencedSenderRejectsDataOnlyMarket(t *testing.T) {
	cfg := multiMarketConfig()
	delete(cfg.Markets, "crypto")
	delete(cfg.Markets, "us_stock")
	cn := newFakeVenue("fxcn", "", fakeStock("600000.SH", "600000", "CNY", "XSHG", 0.01))
	factory := &fakeVenueFactory{venues: map[string]*fakeVenue{"fxcn": cn}}
	opts := Options{Config: cfg}
	legacyMarketOptions(t)(cfg, &opts)
	markets, mErr := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{New: factory.New, Env: core.RunEnvProd, RealAccounts: true})
	if mErr != nil {
		t.Fatal(mErr)
	}
	opts.Markets = markets
	process := NewProcess()
	t.Cleanup(func() { process.Close(); markets.Close() })
	rt, err := process.NewRuntime(opts)
	if rt != nil || err == nil {
		t.Fatalf("legacy sender accepted a market without a broker: %v", err)
	}
	typed, ok := err.(*errs.Error)
	if !ok || !exgvenue.IsNotSupported(typed) ||
		typed.Message() != "market cn_stock has no broker: it can only be researched and backtested" {
		t.Fatalf("data-only market error = %v", err)
	}
	assertNoLegacyResidue(t, process, cn)
}

func assertNoLegacyResidue(t *testing.T, process *Process, venues ...*fakeVenue) {
	t.Helper()
	process.runtimeMu.Lock()
	tracked := len(process.runtimes)
	process.runtimeMu.Unlock()
	process.sharedAccountMu.Lock()
	senders := len(process.fencedSenders)
	process.sharedAccountMu.Unlock()
	if tracked != 0 || senders != 0 {
		t.Fatalf("refused legacy runtime left state behind: runtimes=%d senders=%d", tracked, senders)
	}
	for _, venue := range venues {
		if venue.orders != 0 || venue.closed != 0 {
			t.Fatalf("refused legacy runtime touched venue %s: orders=%d closed=%d", venue.info.ID, venue.orders, venue.closed)
		}
	}
}

// The price state is keyed by instrument: a pair is priced by its sid, and a pair quoted in the base currency
// also prices its base currency (BTC/USDT:USDT prices BTC in USDT); one quoted in another currency does not.
func TestRuntimePriceStateKeysPairsBySid(t *testing.T) {
	f := newMultiMarketFixture(t, nil)
	f.sync(t)
	btc := f.instrument(t, "BTC/USDT:USDT")
	cn := f.instrument(t, "600000.SH")
	aapl := f.instrument(t, "AAPL")
	prices, now := f.rt.Market.Prices, f.rt.Clock.TimeMS()
	prices.SetPriceAt(now, btc, 101, 99)
	prices.SetPriceAt(now, cn, 10.2, 10)
	prices.SetPriceAt(now, aapl, 187, 186)
	if got := prices.GetPriceSafeExpAt(now, btc.ID, "", 1000); got != 100 {
		t.Fatalf("price of %s = %v, want 100", btc.Symbol, got)
	}
	if got := prices.GetPriceSafeExpAt(now, cn.ID, "", 1000); got != 10.1 {
		t.Fatalf("price of %s = %v, want 10.1", cn.Symbol, got)
	}
	if got := prices.GetPriceSafeExpAt(now, aapl.ID, "", 1000); got != 186.5 {
		t.Fatalf("price of %s = %v, want 186.5", aapl.Symbol, got)
	}
	// the currency table follows the instruments quoted in the base currency (USDT): an instrument quoted in
	// CNY or USD is not worth its price in base units without an FX rate, so it prices no currency
	for code, want := range map[string]float64{"BTC": 100, "600000": -1, "AAPL": -1} {
		if got := prices.GetCcyPriceAt(now, code, "", 1000); got != want {
			t.Fatalf("currency price of %s = %v, want %v", code, got, want)
		}
	}
	// an instrument nobody priced is unknown
	if got := prices.GetPriceSafeExpAt(now, f.instrument(t, "ETH/USDT:USDT").ID, "", 1000); got >= 0 {
		t.Fatalf("price of an unpriced instrument = %v, want unknown", got)
	}
}

func (v *fakeVenue) AllMarkets() banexg.MarketMap { return v.GetExg().AllMarkets() }

func (v *fakeVenue) CurrencyByCode(code string) *banexg.Currency {
	return v.GetExg().CurrencyByCode(code)
}

// FetchOHLCV and CancelOrder make the fake a data venue and a broker (banexg.OHLCVFetcher, banexg.OrderTrader).
func (v *fakeVenue) FetchOHLCV(string, string, int64, int, map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	return nil, nil
}

func (v *fakeVenue) CancelOrder(id, symbol string, _ map[string]interface{}) (*banexg.Order, *errs.Error) {
	return &banexg.Order{ID: id, Symbol: symbol}, nil
}
