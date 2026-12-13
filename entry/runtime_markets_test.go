package entry

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// entryFakeVenue is a venue session the entry composition can create through exgmarket.MarketOptions.New: it lists a
// market table and nothing else. Any other exchange call panics (nil interface).
type entryFakeVenue struct {
	banexg.Venue
	info   *banexg.ExgInfo
	base   *banexg.Exchange
	table  banexg.MarketMap
	loads  int
	closed int
}

func newEntryFakeVenue(id, marketType string, markets ...*banexg.Market) *entryFakeVenue {
	v := &entryFakeVenue{info: &banexg.ExgInfo{ID: id, MarketType: marketType}, table: banexg.MarketMap{}}
	v.base = &banexg.Exchange{ExgInfo: v.info}
	v.base.CurrenciesByCode = banexg.CurrencyMap{}
	for _, m := range markets {
		v.table[m.Symbol] = m
		scale := 8.0
		if m.Spot {
			scale = 2
		}
		v.base.CurrenciesByCode[m.Settle] = &banexg.Currency{Code: m.Settle, Precision: scale, PrecMode: banexg.PrecModeDecimalPlace}
	}
	return v
}

func (v *entryFakeVenue) Info() *banexg.ExgInfo    { return v.info }
func (v *entryFakeVenue) GetExg() *banexg.Exchange { return v.base }
func (v *entryFakeVenue) GetNetDisable() bool      { return true }
func (v *entryFakeVenue) SetNetDisable(bool)       {}
func (v *entryFakeVenue) IsContract(marketType string) bool {
	return banexg.IsContract(marketType)
}
func (v *entryFakeVenue) InitLeverageBrackets() *errs.Error { return nil }
func (v *entryFakeVenue) Close() *errs.Error {
	v.closed++
	return nil
}
func (v *entryFakeVenue) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	v.loads++
	v.base.MarketsLock.Lock()
	v.base.Markets = v.table
	v.base.MarketsLock.Unlock()
	return v.table, nil
}
func (v *entryFakeVenue) GetCurMarkets() banexg.MarketMap {
	res := make(banexg.MarketMap, len(v.table))
	for symbol, m := range v.table {
		if v.info.MarketType == "" || m.Type == v.info.MarketType {
			res[symbol] = m
		}
	}
	return res
}
func (v *entryFakeVenue) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	if m := v.table[symbol]; m != nil {
		return m, nil
	}
	return nil, errs.NewMsg(errs.CodeSymbolInvalid, "%s is not listed by %s", symbol, v.info.ID)
}

func entryFakePrecision(amount, price float64) *banexg.Precision {
	return &banexg.Precision{Amount: amount, Price: price, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize}
}

func entryFakePerp(base, quote string) *banexg.Market {
	m := &banexg.Market{Symbol: base + "/" + quote + ":" + quote, Base: base, Quote: quote, Settle: quote, Type: banexg.MarketLinear,
		Swap: true, Contract: true, Linear: true, Active: true, ContractSize: 1, Taker: 0.0005, Maker: 0.0002, Product: base,
		Created: 1567965300000, Precision: entryFakePrecision(0.001, 0.1)}
	m.Limits.Amount.Min, m.Limits.Leverage.Max = 0.001, 125
	return m
}

func entryFakeStock(symbol, quote, mic string, tick float64) *banexg.Market {
	return &banexg.Market{Symbol: symbol, Base: symbol, Quote: quote, Settle: quote, ExgReal: mic, Type: banexg.MarketSpot,
		Asset: banexg.AssetStock, Spot: true, Active: true, Precision: entryFakePrecision(1, tick),
		Stock: &banexg.StockSpec{LotSize: 1}}
}

// entryMarketsFixture is an entry session whose venue sessions come from prepared fakes: what a command gets when
// its configuration names the venues fxc (perps), fxfeed (share data) and fxbrk (share broker).
type entryMarketsFixture struct {
	session             *explicitEntrySession
	crypto, feed, brk   *entryFakeVenue
	calls               []string
	cfg                 *config.Config
	snapshot            *config.Spec
	ctx                 context.Context
	usdtPerp, usdcPerp  string
	feedOnly, brkShared string
}

func newEntryMarketsFixture(t *testing.T, env string, mod func(*config.Config)) *entryMarketsFixture {
	t.Helper()
	f := &entryMarketsFixture{usdtPerp: "BTC/USDT:USDT", usdcPerp: "BTC/USDC:USDC", feedOnly: "NVDA", brkShared: "AAPL"}
	f.crypto = newEntryFakeVenue("fxc", banexg.MarketLinear, entryFakePerp("BTC", "USDT"), entryFakePerp("ETH", "USDT"), entryFakePerp("BTC", "USDC"))
	// the data vendor quotes a finer tick than the broker and lists one share the broker lacks
	f.feed = newEntryFakeVenue("fxfeed", "", entryFakeStock("AAPL", "USD", "XNAS", 0.0001), entryFakeStock("NVDA", "USD", "XNAS", 0.0001))
	f.brk = newEntryFakeVenue("fxbrk", "", entryFakeStock("AAPL", "USD", "XNAS", 0.01))
	venues := map[string]*entryFakeVenue{"fxc": f.crypto, "fxfeed": f.feed, "fxbrk": f.brk}
	f.cfg = &config.Config{
		Env:          env,
		BaseCurrency: "USDT",
		Markets: map[string]*config.MarketConfig{
			// two markets that name the same venue, type and options: one venue session
			"crypto":      {Venue: "fxc", Type: banexg.MarketLinear, Profile: "crypto", Quote: []string{"USDT"}},
			"crypto_usdc": {Venue: "fxc", Type: banexg.MarketLinear, Profile: "crypto", Quote: []string{"USDC"}},
			// a market whose data vendor is not its broker
			"us_stock": {Data: "fxfeed", Broker: "fxbrk", Profile: "us_stock", Asset: []string{banexg.AssetStock}, Quote: []string{"USD"}},
		},
	}
	if mod != nil {
		mod(f.cfg)
	}
	f.snapshot = config.NewSpecWithDirs(f.cfg, t.TempDir(), "")
	ctx, cancel := context.WithCancel(context.Background())
	f.ctx = ctx
	f.session = &explicitEntrySession{process: runtime.NewProcess(), ctx: ctx, netDisable: true,
		newVenue: func(name string, _ map[string]interface{}) (banexg.Venue, *errs.Error) {
			f.calls = append(f.calls, name)
			if venue := venues[name]; venue != nil {
				return venue, nil
			}
			return nil, errs.NewMsg(errs.CodeParamInvalid, "unknown test venue %s", name)
		}}
	t.Cleanup(func() {
		f.session.close()
		cancel()
	})
	return f
}

func (f *entryMarketsFixture) runtime(t *testing.T, mode string) *runtime.Runtime {
	t.Helper()
	rt, err := f.session.newRuntime(f.snapshot, mode, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rt.Close(); rt.Join() })
	return rt
}

// The entry composition (configuration -> venue sessions of the session -> runtime -> SyncMarkets) yields ONE
// runtime that holds every configured market: markets naming the same venue, type and options share one venue
// session, and an instrument that the data vendor and the broker of one market both list is one sid.
func TestEntryRuntimeSharesVenueSessionAndJoinsDataBrokerOnOneSID(t *testing.T) {
	f := newEntryMarketsFixture(t, core.RunEnvDryRun, nil)
	rt := f.runtime(t, core.RunModeBackTest)

	if got := rt.Markets.Labels(); !slices.Equal(got, []string{"crypto", "crypto_usdc", "us_stock"}) {
		t.Fatalf("runtime markets = %v", got)
	}
	slices.Sort(f.calls)
	if !slices.Equal(f.calls, []string{"fxbrk", "fxc", "fxfeed"}) {
		t.Fatalf("venue sessions created = %v, want one per venue", f.calls)
	}
	usdt, usdc, stock := rt.Markets.Get("crypto"), rt.Markets.Get("crypto_usdc"), rt.Markets.Get("us_stock")
	if usdt == nil || usdc == nil || stock == nil {
		t.Fatalf("markets by label: %v %v %v", usdt, usdc, stock)
	}
	if exgvenue.Underlying(usdt.DataExchange()) != any(f.crypto) || usdt.DataExchange() != usdc.DataExchange() {
		t.Fatal("the two markets of one venue do not share its session")
	}
	usdtTrade, usdtErr := usdt.TradeExchange()
	usdcTrade, usdcErr := usdc.TradeExchange()
	if usdtErr != nil || usdcErr != nil || usdtTrade != usdcTrade {
		t.Fatalf("the two markets of one venue do not share its trading session: %v %v", usdtErr, usdcErr)
	}
	// each market owns the instruments its filter accepts
	for symbol, label := range map[string]string{f.usdtPerp: "crypto", f.usdcPerp: "crypto_usdc", f.brkShared: "us_stock", f.feedOnly: "us_stock"} {
		ins, err := rt.Symbols.Resolve(symbol)
		if err != nil {
			t.Fatalf("resolve %s: %v", symbol, err)
		}
		if market := rt.Symbols.MarketOf(ins); market == nil || market.Label != label {
			t.Fatalf("market of %s = %+v, want %s", symbol, market, label)
		}
	}
	// data vendor != broker: one instrument, one sid, data from the vendor, orders and rules from the broker
	aapl, err := rt.Symbols.Resolve(f.brkShared)
	if err != nil {
		t.Fatal(err)
	}
	byFeed, byBroker := rt.Symbols.ByAlias("fxfeed", f.brkShared), rt.Symbols.ByAlias("fxbrk", f.brkShared)
	if byFeed == nil || byBroker == nil || byFeed.ID != aapl.ID || byBroker.ID != aapl.ID {
		t.Fatalf("AAPL of the data venue and of the broker are not one sid: resolve=%d feed=%+v broker=%+v", aapl.ID, byFeed, byBroker)
	}
	registered := 0
	for _, ins := range rt.Symbols.ListMarket(stock) {
		if ins.Symbol == f.brkShared {
			registered++
		}
	}
	if registered != 1 {
		t.Fatalf("AAPL is registered %d times in us_stock, want once", registered)
	}
	if aapl.Tick != 0.01 {
		t.Fatalf("AAPL tick = %v, want the broker's 0.01", aapl.Tick)
	}
	if dataVenue, dataErr := rt.Symbols.DataExchange(aapl); dataErr != nil || exgvenue.Underlying(dataVenue) != any(f.feed) {
		t.Fatalf("data venue of AAPL: %v", dataErr)
	}
	if broker, brokerErr := rt.Symbols.TradeExchange(aapl); brokerErr != nil || exgvenue.Underlying(broker) != any(f.brk) {
		t.Fatalf("trading venue of AAPL: %v", brokerErr)
	}
	// a second composition of the session reuses the venue sessions
	again, againErr := f.session.marketsFor(f.cfg, core.RunModeBackTest)
	if againErr != nil || len(f.calls) != 3 || again.Get("crypto").DataExchange() != usdt.DataExchange() {
		t.Fatalf("a second composition created venue sessions again: %v (%v)", f.calls, againErr)
	}
}

// The back-test entry and the live entry build their runtime through the same start-up (newRuntime: markets,
// runtime, Runtime.SyncMarkets): afterwards the catalog holds the venues' instruments and a short name written in
// `pairs` is the canonical symbol of the market that lists it.
func TestEntryBacktestAndLiveRuntimesRunSyncMarkets(t *testing.T) {
	for _, mode := range []string{core.RunModeBackTest, core.RunModeLive} {
		t.Run(mode, func(t *testing.T) {
			f := newEntryMarketsFixture(t, core.RunEnvDryRun, func(cfg *config.Config) {
				cfg.Pairs = []string{"ETH", "NVDA"}
				cfg.Policies = []*config.RunPolicyConfig{{Name: "fixture", Markets: []string{"crypto_usdc"}, Pairs: []string{"BTC"}}}
			})
			rt := f.runtime(t, mode)
			if f.crypto.loads == 0 || f.feed.loads == 0 || f.brk.loads == 0 {
				t.Fatalf("venue market tables loaded: fxc=%d fxfeed=%d fxbrk=%d", f.crypto.loads, f.feed.loads, f.brk.loads)
			}
			for _, symbol := range []string{"BTC/USDT:USDT", "ETH/USDT:USDT", "BTC/USDC:USDC", "AAPL", "NVDA"} {
				if ins, err := rt.Symbols.Resolve(symbol); err != nil || ins == nil || ins.ID == 0 {
					t.Fatalf("catalog lacks the venue instrument %s: %+v %v", symbol, ins, err)
				}
			}
			want := []string{"ETH/USDT:USDT", "NVDA"}
			if got := rt.Config.View().Pairs; !slices.Equal(got, want) {
				t.Fatalf("configured pairs after the start-up = %v, want %v", got, want)
			}
			var wantSids []int32
			for _, symbol := range want {
				ins, err := rt.Symbols.Resolve(symbol)
				if err != nil {
					t.Fatal(err)
				}
				wantSids = append(wantSids, ins.ID)
			}
			if got := rt.Core.AdmissionPairs(); !slices.Equal(got, wantSids) {
				t.Fatalf("published pairs after the start-up = %v, want %v", got, wantSids)
			}
			if got := rt.Config.View().Policies[0].Pairs; !slices.Equal(got, []string{"BTC/USDC:USDC"}) {
				t.Fatalf("policy pairs after the start-up = %v", got)
			}
			// the caller's configuration is not the runtime's snapshot
			if !slices.Equal(f.cfg.Pairs, []string{"ETH", "NVDA"}) {
				t.Fatalf("the caller's configuration was rewritten: %v", f.cfg.Pairs)
			}
		})
	}
}

// The mixed replay still drives ONE trading venue and refuses two with the typed several-markets error. The live
// compositions (Hub robot, embedded account owner, legacy order sender) take every trading venue: see
// TestAccountsOfOneRuntimeRouteToTheirOwnBrokers.
func TestSingleVenueCompositionsRejectTwoTradingVenues(t *testing.T) {
	assertSeveral := func(t *testing.T, err *errs.Error, operation string) {
		t.Helper()
		if err == nil || !exgvenue.IsNotSupported(err) {
			t.Fatalf("%s with two trading venues: %v, want the typed not-supported error", operation, err)
		}
		if msg := err.Message(); !strings.HasPrefix(msg, operation+" works on one market, this ") || !strings.Contains(msg, "has 2 (crypto, us_stock)") {
			t.Fatalf("%s several-markets error = %q", operation, msg)
		}
	}
	twoVenues := func(cfg *config.Config) { delete(cfg.Markets, "crypto_usdc") }

	t.Run("mixed replay", func(t *testing.T) {
		f := newEntryMarketsFixture(t, core.RunEnvDryRun, twoVenues)
		markets, err := f.session.marketsFor(f.cfg, core.RunModeBackTest)
		if err != nil {
			t.Fatal(err)
		}
		results, replayErr := replayMixedEngines(f.ctx, nil, nil, f.snapshot, markets, []runner.Config{{Mode: runner.Events}}, []ReplayGuest{timeSeriesEngine{}}, nil)
		typed, ok := replayErr.(*errs.Error)
		if results != nil || !ok {
			t.Fatalf("mixed replay with two trading venues: %v", replayErr)
		}
		assertSeveral(t, typed, "mixed factor backtest")
	})
}

func (v *entryFakeVenue) AllMarkets() banexg.MarketMap { return v.GetExg().AllMarkets() }

func (v *entryFakeVenue) CurrencyByCode(code string) *banexg.Currency {
	return v.GetExg().CurrencyByCode(code)
}
