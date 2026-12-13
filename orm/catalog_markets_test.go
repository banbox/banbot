package orm

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// marketVenue is a venue session with a fixed market table, the way a banexg adapter exposes one: LoadMarkets
// fills the adapter-owned market store (exgvenue.AllMarkets) and GetCurMarkets is the part of the session's market
// type. Any other exchange call panics (nil interface).
type marketVenue struct {
	banexg.BanExchange
	info    *banexg.ExgInfo
	base    *banexg.Exchange
	table   banexg.MarketMap
	loads   int
	offline bool
}

func newMarketVenue(id, marketType string, markets ...*banexg.Market) *marketVenue {
	v := &marketVenue{info: &banexg.ExgInfo{ID: id, MarketType: marketType}, table: banexg.MarketMap{}}
	v.base = &banexg.Exchange{ExgInfo: v.info}
	for _, m := range markets {
		v.table[m.Symbol] = m
	}
	return v
}

func (v *marketVenue) Info() *banexg.ExgInfo    { return v.info }
func (v *marketVenue) GetExg() *banexg.Exchange { return v.base }
func (v *marketVenue) GetNetDisable() bool      { return v.offline }
func (v *marketVenue) IsContract(marketType string) bool {
	return marketType == banexg.MarketLinear || marketType == banexg.MarketInverse
}

func (v *marketVenue) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	v.loads++
	v.base.MarketsLock.Lock()
	v.base.Markets = v.table
	v.base.MarketsLock.Unlock()
	return v.table, nil
}

func (v *marketVenue) GetCurMarkets() banexg.MarketMap {
	res := make(banexg.MarketMap, len(v.table))
	for symbol, m := range v.table {
		if v.info.MarketType == "" || m.Type == v.info.MarketType {
			res[symbol] = m
		}
	}
	return res
}

// stockAt is listedStockMarket with a time zone, so two venues can disagree on the calendar reference.
func stockAt(symbol, mic string, tick float64, tz string) *banexg.Market {
	m := listedStockMarket(symbol, mic, tick)
	m.TimeZone = tz
	return m
}

func marketReport(reports []*MarketSyncReport, market, role string) *MarketSyncReport {
	for _, report := range reports {
		if report.Market == market && report.Role == role {
			return report
		}
	}
	return nil
}

func symbolsOf(items map[int32]*Instrument) []string {
	res := make([]string, 0, len(items))
	for _, ins := range items {
		res = append(res, ins.Symbol)
	}
	slices.Sort(res)
	return res
}

type twoMarketFixture struct {
	catalog            *Catalog
	markets            *exgmarket.Markets
	crypto, stocks     *exgmarket.MarketCtx
	binance, feed, brk *marketVenue
	reports            []*MarketSyncReport
}

// newTwoMarketFixture is a runtime with a crypto perp market (one venue for data and orders) and a US stock
// market whose data vendor differs from its broker, on a catalog without storage.
func newTwoMarketFixture(t *testing.T) *twoMarketFixture {
	t.Helper()
	f := &twoMarketFixture{
		binance: newMarketVenue("binance", banexg.MarketLinear,
			cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"), cryptoPerpMarket("ETH/USDT:USDT", "ETH", "USDT"),
			cryptoSpotMarket("BTC/USDT", "BTC", "USDT")),
		// the vendor quotes a finer tick and knows the listing exchange's local time zone
		feed: newMarketVenue("feed", "", stockAt("AAPL", "XNAS", 0.0001, "America/New_York"), stockAt("NVDA", "XNAS", 0.0001, "America/New_York")),
		// the broker has the tradable tick, reports times in UTC and lists one share the vendor lacks
		brk: newMarketVenue("brk", "", stockAt("AAPL", "XNAS", 0.01, ""), stockAt("MSFT", "XNAS", 0.01, "")),
	}
	f.markets = &exgmarket.Markets{}
	f.crypto = f.markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"},
		Accounts: []string{config.DefAcc}}, f.binance, f.binance)
	f.stocks = f.markets.AddMarket(&exgmarket.MarketCtx{Label: "us_stock", Assets: []string{banexg.AssetStock},
		Accounts: []string{config.DefAcc}}, f.feed, f.brk)
	f.catalog = NewCatalogWithAllocator(nil)
	f.catalog.BindMarkets(f.markets)
	reports, err := f.catalog.SyncMarkets(context.Background(), f.markets, MarketSyncOptions{NowMS: 1000})
	if err != nil {
		t.Fatal(err)
	}
	f.reports = reports
	return f
}

// Without storage SyncMarkets registers every market's instruments from its data venue; a broker that differs
// from the data venue lands on the same sid with its own alias, its facts win and the calendar stays the data
// venue's.
func TestSyncMarketsRegistersEachMarketFromItsDataVenue(t *testing.T) {
	f := newTwoMarketFixture(t)
	c := f.catalog
	if c.Markets() != f.markets {
		t.Fatal("BindMarkets did not attach the markets")
	}
	if len(f.reports) != 3 {
		t.Fatalf("reports = %d, want crypto/data, us_stock/data, us_stock/broker", len(f.reports))
	}
	for i, want := range []MarketSyncReport{
		{Market: "crypto", Venue: "binance", Role: "data", Authority: true, Listed: 2, SyncReport: SyncReport{Added: 2, Aliased: 2}},
		// the data venue of a market with another broker only contributes identity
		{Market: "us_stock", Venue: "feed", Role: "data", Authority: false, Listed: 2, SyncReport: SyncReport{Added: 2, Aliased: 2}},
		// the broker is the rule authority: AAPL gets its facts, MSFT is new, both get the broker's alias
		{Market: "us_stock", Venue: "brk", Role: "broker", Authority: true, Listed: 2, SyncReport: SyncReport{Added: 1, Updated: 1, Aliased: 2}},
	} {
		if got := *f.reports[i]; got != want {
			t.Fatalf("report %d = %+v\n want %+v", i, got, want)
		}
	}
	if f.binance.loads != 1 || f.feed.loads != 1 || f.brk.loads != 1 {
		t.Fatalf("market tables loaded %d/%d/%d times, want once each", f.binance.loads, f.feed.loads, f.brk.loads)
	}

	// the market type filter keeps the spot instrument of the linear session out
	if c.SymbolCount() != 5 || c.Get("binance", "BTC/USDT") != nil {
		t.Fatalf("catalog holds %d instruments, want 2 perps and 3 shares", c.SymbolCount())
	}
	btc := c.Get("binance", "BTC/USDT:USDT")
	if btc == nil || btc.Kind != KindPerp || c.ByAlias("binance", "BTC/USDT:USDT") != btc {
		t.Fatalf("perp = %+v", btc)
	}

	// one instrument, two aliases
	aapl := c.Get("XNAS", "AAPL")
	if aapl == nil || aapl.ID <= 0 {
		t.Fatalf("AAPL is not registered under its listing exchange: %+v", aapl)
	}
	if c.Get("feed", "AAPL") != nil || c.Get("brk", "AAPL") != nil {
		t.Fatal("a listed share must not be scoped to a venue")
	}
	wantAliases := []*SymbolAlias{{Sid: aapl.ID, Source: "brk", RawID: "AAPL"}, {Sid: aapl.ID, Source: "feed", RawID: "AAPL"}}
	if got := c.Aliases(aapl.ID); !reflect.DeepEqual(got, wantAliases) {
		t.Fatalf("aliases of AAPL = %+v, want one per venue on one sid", got)
	}
	if c.ResolveVenue("feed", "AAPL") != aapl || c.ResolveVenue("brk", "AAPL") != aapl {
		t.Fatal("both venues must resolve AAPL to the same instrument")
	}
	// the broker's facts win ...
	if aapl.Tick != 0.01 {
		t.Fatalf("AAPL tick = %v, want the broker's 0.01", aapl.Tick)
	}
	// ... but the calendar reference stays the data venue's
	fromFeed, err := NewInstrument("feed", f.feed.info, f.feed.table["AAPL"])
	if err != nil {
		t.Fatal(err)
	}
	fromBroker, err := NewInstrument("brk", f.brk.info, f.brk.table["AAPL"])
	if err != nil {
		t.Fatal(err)
	}
	if fromFeed.TZ == fromBroker.TZ {
		t.Fatal("test premise: the two venues must disagree on the calendar reference")
	}
	if aapl.CalendarID != fromFeed.CalendarID || aapl.TZ != fromFeed.TZ {
		t.Fatalf("AAPL calendar = %s/%s, want the data venue's %s/%s", aapl.CalendarID, aapl.TZ, fromFeed.CalendarID, fromFeed.TZ)
	}
	// an instrument only the vendor lists keeps the vendor's facts; one only the broker lists carries the broker's
	if nvda := c.Get("XNAS", "NVDA"); nvda == nil || nvda.Tick != 0.0001 || c.ByAlias("brk", "NVDA") != nil {
		t.Fatalf("NVDA = %+v", nvda)
	}
	if msft := c.Get("XNAS", "MSFT"); msft == nil || msft.Tick != 0.01 || c.ByAlias("feed", "MSFT") != nil || c.ByAlias("brk", "MSFT") != msft {
		t.Fatalf("MSFT = %+v", msft)
	}

	// a second sync finds everything in place
	again, syncErr := c.SyncMarkets(context.Background(), f.markets, MarketSyncOptions{NowMS: 2000})
	if syncErr != nil {
		t.Fatal(syncErr)
	}
	for _, report := range again {
		if report.SyncReport != (SyncReport{}) || report.Persisted {
			t.Fatalf("repeated sync of %s/%s = %+v, want nothing to do", report.Market, report.Role, report)
		}
	}
	if c.SymbolCount() != 5 || c.Get("XNAS", "AAPL").ID != aapl.ID || c.Get("XNAS", "AAPL").Tick != 0.01 {
		t.Fatal("a repeated sync changed the catalog")
	}
}

func TestCatalogMarketMembership(t *testing.T) {
	f := newTwoMarketFixture(t)
	c := f.catalog
	btc, aapl, msft := c.Get("binance", "BTC/USDT:USDT"), c.Get("XNAS", "AAPL"), c.Get("XNAS", "MSFT")

	if c.MarketOf(btc) != f.crypto || c.MarketOf(aapl) != f.stocks || c.MarketOf(msft) != f.stocks {
		t.Fatalf("MarketOf = %v/%v/%v", c.MarketOf(btc), c.MarketOf(aapl), c.MarketOf(msft))
	}
	if c.MarketOfSID(btc.ID) != f.crypto || c.MarketOfSID(aapl.ID) != f.stocks || c.MarketOfSID(9999) != nil {
		t.Fatal("MarketOfSID disagrees with MarketOf")
	}
	if c.MarketOfSymbol("AAPL") != f.stocks || c.MarketOfSymbol("ETH/USDT:USDT") != f.crypto || c.MarketOfSymbol("GHOST") != nil {
		t.Fatal("MarketOfSymbol is wrong")
	}
	if c.MarketOf(nil) != nil || (*Catalog)(nil).MarketOf(btc) != nil {
		t.Fatal("nil arguments have no market")
	}
	if !c.InMarket(btc, f.crypto) || c.InMarket(btc, f.stocks) || !c.InMarket(aapl, f.stocks) || c.InMarket(aapl, f.crypto) {
		t.Fatal("InMarket crossed the markets")
	}
	// listed by the broker only: still an instrument of the market
	if !c.InMarket(msft, f.stocks) || c.InMarket(msft, nil) || c.InMarket(nil, f.stocks) {
		t.Fatal("InMarket through the trading venue is wrong")
	}
	// on the venue, but refused by the market's instrument filter
	spot, err := NewInstrument("binance", f.binance.info, f.binance.table["BTC/USDT"])
	if err != nil {
		t.Fatal(err)
	}
	if c.InMarket(spot, f.crypto) {
		t.Fatal("the market type filter must keep a spot instrument out of the linear market")
	}
	// an instrument no market lists
	outside := &Instrument{ID: 900, Scope: "elsewhere", Symbol: "X/USDT:USDT", Asset: banexg.AssetCrypto, Kind: KindPerp, Quote: "USDT", Settle: "USDT"}
	if c.MarketOf(outside) != nil || c.MarketFor(outside) != nil {
		t.Fatal("an instrument outside every market must not be given a market when the runtime has several")
	}

	if got := symbolsOf(c.ListMarket(f.crypto)); !slices.Equal(got, []string{"BTC/USDT:USDT", "ETH/USDT:USDT"}) {
		t.Fatalf("crypto lists %v", got)
	}
	if got := symbolsOf(c.ListMarket(f.stocks)); !slices.Equal(got, []string{"AAPL", "MSFT", "NVDA"}) {
		t.Fatalf("us_stock lists %v", got)
	}
	if got := slices.Sorted(maps.Keys(c.MarketSymbols(f.stocks))); !slices.Equal(got, []string{"AAPL", "MSFT", "NVDA"}) {
		t.Fatalf("MarketSymbols = %v", got)
	}
	if len(c.ListMarket(nil)) != 0 {
		t.Fatal("ListMarket(nil) must be empty")
	}
	// MarketOf records the calendars of the instruments it placed
	if got := f.stocks.Calendars(); !slices.Equal(got, []string{aapl.CalendarID}) {
		t.Fatalf("us_stock calendars = %v, want [%s]", got, aapl.CalendarID)
	}

	// Resolve walks the markets, ResolveIn stays in one
	for symbol, want := range map[string]*Instrument{"AAPL": aapl, "MSFT": msft, "BTC/USDT:USDT": btc} {
		if got, resolveErr := c.Resolve(symbol); resolveErr != nil || got != want {
			t.Fatalf("Resolve(%s) = %+v, %v", symbol, got, resolveErr)
		}
	}
	_, resolveErr := c.Resolve("BTC/USDT")
	if resolveErr == nil || resolveErr.Code != core.ErrInvalidSymbol || !strings.Contains(resolveErr.Short(), "BTC/USDT is not an instrument of markets crypto, us_stock") {
		t.Fatalf("Resolve of a symbol no market accepts = %v", resolveErr)
	}
	if got, inErr := c.ResolveIn(f.stocks, "AAPL"); inErr != nil || got != aapl {
		t.Fatalf("ResolveIn(us_stock, AAPL) = %+v, %v", got, inErr)
	}
	_, inErr := c.ResolveIn(f.crypto, "AAPL")
	if inErr == nil || inErr.Code != core.ErrInvalidSymbol || !strings.Contains(inErr.Short(), "AAPL is not an instrument of market crypto") {
		t.Fatalf("ResolveIn across markets = %v", inErr)
	}
	if _, inErr = c.ResolveIn(nil, "AAPL"); inErr == nil || inErr.Code != core.ErrBadConfig {
		t.Fatalf("ResolveIn without a market = %v", inErr)
	}
}

func TestCatalogInstrumentExchanges(t *testing.T) {
	f := newTwoMarketFixture(t)
	c := f.catalog
	btc, aapl := c.Get("binance", "BTC/USDT:USDT"), c.Get("XNAS", "AAPL")

	data, err := c.DataExchange(aapl)
	if err != nil || data != banexg.BanExchange(f.feed) {
		t.Fatalf("data venue of AAPL = %v, %v; want feed", exgvenue.VenueID(data), err)
	}
	trade, err := c.TradeExchange(aapl)
	if err != nil || trade != banexg.BanExchange(f.brk) {
		t.Fatalf("trading venue of AAPL = %v, %v; want brk", exgvenue.VenueID(trade), err)
	}
	if c.PaperExchange(aapl) != banexg.BanExchange(f.brk) {
		t.Fatal("simulated fills of AAPL must use the broker's rules")
	}
	if data, err = c.DataExchange(btc); err != nil || data != banexg.BanExchange(f.binance) {
		t.Fatalf("data venue of BTC = %v, %v", exgvenue.VenueID(data), err)
	}
	if trade, err = c.TradeExchange(btc); err != nil || trade != banexg.BanExchange(f.binance) || c.PaperExchange(btc) != banexg.BanExchange(f.binance) {
		t.Fatalf("trading venue of BTC = %v, %v", exgvenue.VenueID(trade), err)
	}
	if c.SymbolExchange("AAPL") != banexg.BanExchange(f.feed) || c.SymbolPaperExchange("AAPL") != banexg.BanExchange(f.brk) ||
		c.SymbolExchange("GHOST") != nil || c.SymbolPaperExchange("GHOST") != nil {
		t.Fatal("symbol venue lookup is wrong")
	}

	// outside every market: typed errors, no guessed venue, no panic
	outside := &Instrument{ID: 900, Scope: "elsewhere", Symbol: "X/USDT:USDT", Asset: banexg.AssetCrypto, Kind: KindPerp, Quote: "USDT", Settle: "USDT"}
	for name, call := range map[string]func(*Instrument) (banexg.BanExchange, *errs.Error){"data": c.DataExchange, "trade": c.TradeExchange} {
		for _, ins := range []*Instrument{outside, nil} {
			exchange, callErr := call(ins)
			if exchange != nil || !exgvenue.IsNotSupported(callErr) || !strings.Contains(callErr.Short(), "belongs to no market of this runtime") {
				t.Fatalf("%s venue of an instrument outside every market = %v, %v", name, exchange, callErr)
			}
		}
	}
	if _, err = c.DataExchange(outside); !strings.Contains(err.Short(), "elsewhere:X/USDT:USDT") {
		t.Fatalf("error %q does not name the instrument", err.Short())
	}
	if c.PaperExchange(outside) != nil {
		t.Fatal("an instrument outside every market has no paper venue")
	}

	// a market without a broker: data works, trading is a typed error naming the market
	vendor := newMarketVenue("tushare", "", stockAt("600000", "XSHG", 0.01, "Asia/Shanghai"))
	markets := &exgmarket.Markets{}
	research := markets.AddMarket(&exgmarket.MarketCtx{Label: "cn_stock"}, vendor, nil)
	markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear}, f.binance, f.binance)
	catalog := NewCatalogWithAllocator(nil)
	catalog.BindMarkets(markets)
	if _, err = catalog.SyncMarkets(nil, markets, MarketSyncOptions{}); err != nil {
		t.Fatal(err)
	}
	share := catalog.Get("XSHG", "600000")
	if share == nil || catalog.MarketOf(share) != research {
		t.Fatalf("share = %+v in market %v", share, catalog.MarketOf(share))
	}
	if data, err = catalog.DataExchange(share); err != nil || data != banexg.BanExchange(vendor) {
		t.Fatalf("data venue of a research market = %v, %v", data, err)
	}
	trade, err = catalog.TradeExchange(share)
	if trade != nil || !exgvenue.IsNotSupported(err) || !strings.Contains(err.Short(), "market cn_stock has no broker") {
		t.Fatalf("trading venue of a research market = %v, %v", trade, err)
	}
	if catalog.PaperExchange(share) != banexg.BanExchange(vendor) {
		t.Fatal("simulated fills of a research market use the data venue")
	}
}

func TestCatalogMarketSymbol(t *testing.T) {
	venue := newMarketVenue("binance", banexg.MarketSpot,
		cryptoSpotMarket("BTC/USDT", "BTC", "USDT"), cryptoSpotMarket("BTC/USDC", "BTC", "USDC"),
		cryptoSpotMarket("ETH/USDT", "ETH", "USDT"), cryptoSpotMarket("ETH/BTC", "ETH", "BTC"),
		cryptoSpotMarket("SOL/USDC", "SOL", "USDC"), cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
	markets := &exgmarket.Markets{}
	usdt := markets.AddMarket(&exgmarket.MarketCtx{Label: "usdt", Type: banexg.MarketSpot, Quotes: []string{"USDT"}}, venue, venue)
	multi := markets.AddMarket(&exgmarket.MarketCtx{Label: "multi", Type: banexg.MarketSpot, Quotes: []string{"USDC", "USDT"}}, venue, venue)
	open := markets.AddMarket(&exgmarket.MarketCtx{Label: "open", Type: banexg.MarketSpot}, venue, venue)
	c := NewCatalogWithAllocator(nil)
	c.BindMarkets(markets)
	if _, err := c.SyncMarkets(context.Background(), markets, MarketSyncOptions{}); err != nil {
		t.Fatal(err)
	}

	resolves := func(market *exgmarket.MarketCtx, name, want string, prefer ...string) {
		t.Helper()
		got, err := c.MarketSymbol(market, name, prefer...)
		if err != nil || got != want {
			t.Fatalf("MarketSymbol(%s, %q, %v) = %q, %v; want %q", market.Label, name, prefer, got, err, want)
		}
	}
	fails := func(market *exgmarket.MarketCtx, name string, parts ...string) {
		t.Helper()
		got, err := c.MarketSymbol(market, name)
		if err == nil || got != "" || err.Code != core.ErrInvalidSymbol {
			t.Fatalf("MarketSymbol(%s, %q) = %q, %v; want ErrInvalidSymbol", market.Label, name, got, err)
		}
		for _, part := range parts {
			if !strings.Contains(err.Short(), part) {
				t.Fatalf("error %q does not contain %q", err.Short(), part)
			}
		}
	}

	// an exact symbol of the venue
	resolves(usdt, "BTC/USDT", "BTC/USDT")
	resolves(usdt, " ETH/USDT ", "ETH/USDT")
	resolves(open, "ETH/BTC", "ETH/BTC")
	// a short name expands with the market's quote preference
	resolves(usdt, "BTC", "BTC/USDT")
	resolves(usdt, "ETH", "ETH/USDT")
	resolves(multi, "BTC", "BTC/USDC")
	// the second preference applies when the first has no such instrument
	resolves(multi, "ETH", "ETH/USDT")
	// the caller's preference (the base currency) ranks after the market's own
	resolves(open, "BTC", "BTC/USDC", "USDC")
	resolves(open, "BTC", "BTC/USDT", "USDT", "USDC")
	resolves(multi, "BTC", "BTC/USDC", "USDT")
	// one candidate needs no preference
	resolves(open, "SOL", "SOL/USDC")

	// several instruments with that base and nothing to prefer one
	fails(open, "BTC", "BTC is ambiguous in market open: BTC/USDC, BTC/USDT; write the full symbol or set markets.open.quote")
	fails(open, "ETH", "ETH is ambiguous in market open: ETH/BTC, ETH/USDT")
	// unknown names, and instruments the market's filter refuses
	fails(usdt, "DOGE", "DOGE is not an instrument of market usdt (venue binance)")
	fails(usdt, "BTC/USDC", "BTC/USDC is not an instrument of market usdt")
	fails(usdt, "SOL", "SOL is not an instrument of market usdt")
	fails(usdt, "BTC/USDT:USDT", "BTC/USDT:USDT is not an instrument of market usdt")
	fails(usdt, "  ", "empty symbol in market usdt")
	if _, err := c.MarketSymbol(nil, "BTC"); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("MarketSymbol without a market = %v", err)
	}

	got, err := c.ResolveMarketSymbols(usdt, []string{"BTC", "ETH/USDT", "BTC/USDT", "ETH"})
	if err != nil || !slices.Equal(got, []string{"BTC/USDT", "ETH/USDT"}) {
		t.Fatalf("ResolveMarketSymbols = %v, %v; want order kept and duplicates dropped", got, err)
	}
	if _, err = c.ResolveMarketSymbols(usdt, []string{"BTC", "DOGE"}); err == nil || !strings.Contains(err.Short(), "DOGE") {
		t.Fatalf("ResolveMarketSymbols with an unknown name = %v", err)
	}
}

func TestCatalogFindMarket(t *testing.T) {
	spotVenue := newMarketVenue("binance", banexg.MarketSpot,
		cryptoSpotMarket("BTC/USDT", "BTC", "USDT"), cryptoSpotMarket("BTC/USDC", "BTC", "USDC"), cryptoSpotMarket("ETH/USDT", "ETH", "USDT"))
	perpVenue := newMarketVenue("binance", banexg.MarketLinear,
		cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"), cryptoPerpMarket("SOL/USDT:USDT", "SOL", "USDT"))
	markets := &exgmarket.Markets{}
	perp := markets.AddMarket(&exgmarket.MarketCtx{Label: "perp", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, perpVenue, perpVenue)
	spot := markets.AddMarket(&exgmarket.MarketCtx{Label: "spot", Type: banexg.MarketSpot, Quotes: []string{"USDT"}}, spotVenue, spotVenue)
	// "wide" lists the venue's spot instruments again, without a quote filter
	wide := markets.AddMarket(&exgmarket.MarketCtx{Label: "wide", Type: banexg.MarketSpot}, spotVenue, spotVenue)
	c := NewCatalogWithAllocator(nil)
	if _, _, err := c.FindMarket("BTC", nil); err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), "no market is configured") {
		t.Fatalf("FindMarket without markets = %v", err)
	}
	c.BindMarkets(markets)
	if _, err := c.SyncMarkets(context.Background(), markets, MarketSyncOptions{}); err != nil {
		t.Fatal(err)
	}

	finds := func(name string, labels []string, wantMarket *exgmarket.MarketCtx, wantSymbol string) {
		t.Helper()
		market, symbol, err := c.FindMarket(name, labels)
		if err != nil || market != wantMarket || symbol != wantSymbol {
			t.Fatalf("FindMarket(%q, %v) = %v, %q, %v; want %s, %q", name, labels, market, symbol, err, wantMarket.Label, wantSymbol)
		}
	}
	// label order decides among all markets
	finds("BTC", nil, perp, "BTC/USDT:USDT")
	finds("SOL", nil, perp, "SOL/USDT:USDT")
	finds("BTC/USDT:USDT", nil, perp, "BTC/USDT:USDT")
	// the label restriction picks the market the name is meant for
	finds("BTC", []string{"spot"}, spot, "BTC/USDT")
	finds("ETH", []string{"spot", "wide"}, spot, "ETH/USDT")
	finds("BTC/USDT", []string{"perp", "spot"}, spot, "BTC/USDT")
	// a name the first market does not know falls through to the next
	finds("ETH", nil, spot, "ETH/USDT")
	finds("BTC/USDC", nil, wide, "BTC/USDC")

	// a symbol two markets list is two instruments, not a conflict: FindMarket answers with the first market asked,
	// FindMarkets with every market
	finds("BTC/USDT", []string{"wide"}, wide, "BTC/USDT")
	finds("ETH", []string{"wide"}, wide, "ETH/USDT")
	refs, err := c.FindMarkets("BTC/USDT", []string{"wide", "spot"})
	if err != nil || len(refs) != 2 || refs[0].Market != spot || refs[1].Market != wide || refs[0].Symbol != "BTC/USDT" || refs[1].Symbol != "BTC/USDT" {
		t.Fatalf("FindMarkets of a symbol two markets list = %+v, %v", refs, err)
	}
	// `label@symbol` names one market
	finds("wide@BTC/USDT", nil, wide, "BTC/USDT")
	finds("spot@BTC", nil, spot, "BTC/USDT")
	// not listed by the market ahead: no conflict
	finds("BTC/USDC", []string{"wide"}, wide, "BTC/USDC")

	// unknown everywhere
	_, _, err = c.FindMarket("DOGE", nil)
	if err == nil || err.Code != core.ErrInvalidSymbol || !strings.Contains(err.Short(), "DOGE is not an instrument of markets perp, spot, wide") {
		t.Fatalf("FindMarket of an unknown name = %v", err)
	}
	_, _, err = c.FindMarket("DOGE", []string{"perp", "spot"})
	if err == nil || !strings.Contains(err.Short(), "DOGE is not an instrument of markets perp, spot") {
		t.Fatalf("FindMarket of an unknown name in two markets = %v", err)
	}
	// one market asked: its own answer
	_, _, err = c.FindMarket("ETH", []string{"perp"})
	if err == nil || err.Code != core.ErrInvalidSymbol || !strings.Contains(err.Short(), "ETH is not an instrument of market perp (venue binance)") {
		t.Fatalf("FindMarket restricted to one market = %v", err)
	}
	// an ambiguous short name is reported as such, not as unknown
	_, _, err = c.FindMarket("BTC", []string{"wide"})
	if err == nil || !strings.Contains(err.Short(), "BTC is ambiguous in market wide: BTC/USDC, BTC/USDT") {
		t.Fatalf("FindMarket of an ambiguous name = %v", err)
	}
}

func TestCatalogResolveConfigSymbols(t *testing.T) {
	spotVenue := newMarketVenue("binance", banexg.MarketSpot,
		cryptoSpotMarket("BTC/USDT", "BTC", "USDT"), cryptoSpotMarket("BTC/USDC", "BTC", "USDC"), cryptoSpotMarket("ETH/USDT", "ETH", "USDT"))
	perpVenue := newMarketVenue("binance", banexg.MarketLinear,
		cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"), cryptoPerpMarket("ETH/USDT:USDT", "ETH", "USDT"),
		cryptoPerpMarket("SOL/USDT:USDT", "SOL", "USDT"))
	markets := &exgmarket.Markets{}
	// the perp market leaves the quote to the configuration's base currency
	markets.AddMarket(&exgmarket.MarketCtx{Label: "perp", Type: banexg.MarketLinear}, perpVenue, perpVenue)
	markets.AddMarket(&exgmarket.MarketCtx{Label: "spot", Type: banexg.MarketSpot}, spotVenue, spotVenue)
	c := NewCatalogWithAllocator(nil)
	c.BindMarkets(markets)
	if _, err := c.SyncMarkets(context.Background(), markets, MarketSyncOptions{}); err != nil {
		t.Fatal(err)
	}
	newConfig := func() *config.Config {
		return &config.Config{
			BaseCurrency: "USDT",
			Markets: map[string]*config.MarketConfig{
				"perp": {Venue: "binance", Type: banexg.MarketLinear},
				"spot": {Venue: "binance", Type: banexg.MarketSpot},
			},
		}
	}

	cfg := newConfig()
	cfg.Pairs = []string{"BTC", "ETH/USDT", "BTC/USDT:USDT", "SOL"}
	cfg.Policies = []*config.RunPolicyConfig{
		{Name: "on_spot", Markets: []string{"spot"}, Pairs: []string{"BTC", "ETH", "BTC/USDT"},
			PairParams: map[string]map[string]float64{"ETH": {"len": 7}, "BTC/USDC": {"len": 9}}},
		{Name: "everywhere", Pairs: []string{"ETH", "BTC/USDC"}, PairParams: map[string]map[string]float64{"SOL": {"len": 3}}},
		nil,
		{Name: "no_pairs"},
	}
	if err := c.ResolveConfigSymbols(cfg); err != nil {
		t.Fatal(err)
	}
	// short names take the base currency as quote; duplicates after resolution are dropped
	if want := []string{"BTC/USDT:USDT", "BTC/USDT", "ETH/USDT", "SOL/USDT:USDT"}; !slices.Equal(cfg.Pairs, want) {
		t.Fatalf("pairs = %v, want %v", cfg.Pairs, want)
	}
	spotPolicy := cfg.Policies[0]
	if want := []string{"BTC/USDT", "ETH/USDT"}; !slices.Equal(spotPolicy.Pairs, want) {
		t.Fatalf("policy pairs in its own market = %v, want %v", spotPolicy.Pairs, want)
	}
	if want := map[string]map[string]float64{"ETH/USDT": {"len": 7}, "BTC/USDC": {"len": 9}}; !reflect.DeepEqual(spotPolicy.PairParams, want) {
		t.Fatalf("policy pair_params = %v, want %v", spotPolicy.PairParams, want)
	}
	all := cfg.Policies[1]
	if want := []string{"ETH/USDT:USDT", "ETH/USDT", "BTC/USDC"}; !slices.Equal(all.Pairs, want) {
		t.Fatalf("policy pairs over every market = %v, want %v", all.Pairs, want)
	}
	if want := map[string]map[string]float64{"SOL/USDT:USDT": {"len": 3}}; !reflect.DeepEqual(all.PairParams, want) {
		t.Fatalf("pair_params over every market = %v, want %v", all.PairParams, want)
	}
	if len(cfg.Policies[3].Pairs) != 0 || cfg.Policies[3].PairParams != nil {
		t.Fatalf("a policy without names was changed: %+v", cfg.Policies[3])
	}
	// resolving twice changes nothing
	before := slices.Clone(cfg.Pairs)
	if err := c.ResolveConfigSymbols(cfg); err != nil || !slices.Equal(cfg.Pairs, before) {
		t.Fatalf("second resolve = %v, %v", cfg.Pairs, err)
	}
	if err := c.ResolveConfigSymbols(nil); err != nil {
		t.Fatalf("nil config = %v", err)
	}

	bad := newConfig()
	bad.Pairs = []string{"BTC", "DOGE"}
	if err := c.ResolveConfigSymbols(bad); err == nil || err.Code != core.ErrInvalidSymbol || !strings.Contains(err.Short(), "DOGE is not an instrument of markets perp, spot") {
		t.Fatalf("unknown pair = %v", err)
	}
	bad = newConfig()
	bad.Policies = []*config.RunPolicyConfig{{Name: "p1", Markets: []string{"spot"}, Pairs: []string{"SOL"}}}
	if err := c.ResolveConfigSymbols(bad); err == nil || err.Code != core.ErrInvalidSymbol ||
		!strings.Contains(err.Short(), "run_policy p1: ") || !strings.Contains(err.Short(), "SOL is not an instrument of market spot") {
		t.Fatalf("policy pair outside the policy's market = %v", err)
	}
	bad = newConfig()
	bad.Policies = []*config.RunPolicyConfig{{Name: "p2", Markets: []string{"perp"}, PairParams: map[string]map[string]float64{"BTC/USDC": {"len": 1}}}}
	if err := c.ResolveConfigSymbols(bad); err == nil || err.Code != core.ErrInvalidSymbol ||
		!strings.Contains(err.Short(), "run_policy p2 pair_params: ") || !strings.Contains(err.Short(), "BTC/USDC is not an instrument of market perp") {
		t.Fatalf("pair_params key outside the policy's market = %v", err)
	}
}

func TestCatalogRuleProfileComesFromTheMarket(t *testing.T) {
	venue := newMarketVenue("feed", "", stockAt("AAPL", "XNAS", 0.01, "America/New_York"))
	c := NewCatalogWithAllocator(nil)
	free := &exgmarket.Markets{}
	free.AddMarket(&exgmarket.MarketCtx{Label: "shares"}, venue, nil)
	if _, err := c.SyncMarkets(context.Background(), free, MarketSyncOptions{}); err != nil {
		t.Fatal(err)
	}
	aapl := c.Get("XNAS", "AAPL")
	if aapl == nil {
		t.Fatal("AAPL was not registered")
	}
	// no market bound: a stock has no default profile, whatever currency it is priced in
	if _, err := c.RuleSet(aapl.ID); err == nil || !strings.Contains(err.Error(), "no rule profile") || DefaultRuleProfile(aapl) != "" {
		t.Fatalf("a stock outside every market must not get a currency-guessed profile: %v", err)
	}

	// the market says which rules its instruments follow
	markets := &exgmarket.Markets{}
	market := markets.AddMarket(&exgmarket.MarketCtx{Label: "shares", Profile: "hk_stock"}, venue, nil)
	c.BindMarkets(markets)
	if c.MarketOf(aapl) != market {
		t.Fatal("AAPL is not in the bound market")
	}
	rules, err := c.RuleSet(aapl.ID)
	if err != nil {
		t.Fatal(err)
	}
	if rules.Profile() != "hk_stock" {
		t.Fatalf("profile after BindMarkets = %q, want the market's hk_stock (cached rule sets must be dropped)", rules.Profile())
	}

	// a profile the embedded rules do not have is an error, not a silent default
	unknown := &exgmarket.Markets{}
	unknown.AddMarket(&exgmarket.MarketCtx{Label: "shares", Profile: "no_such_profile"}, venue, nil)
	c.BindMarkets(unknown)
	if _, err = c.RuleSet(aapl.ID); err == nil || !strings.Contains(err.Error(), "no_such_profile") {
		t.Fatalf("unknown market profile error = %v", err)
	}

	// an instrument outside the bound markets gets only the default of its asset class: none for a stock
	other := &exgmarket.Markets{}
	other.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Profile: "crypto", Assets: []string{banexg.AssetCrypto}}, venue, nil)
	c.BindMarkets(other)
	if c.MarketOf(aapl) != nil {
		t.Fatal("the asset filter must keep AAPL out of the crypto market")
	}
	if rules, err = c.RuleSet(aapl.ID); err == nil || !strings.Contains(err.Error(), "no rule profile") {
		t.Fatalf("profile outside every market = %v, %v; want the typed no-profile error", rules, err)
	}
}

// The persisted path: only a live run with an authoritative market table refreshes stored facts and listing
// state. A back-test, a data run or an offline session loads what the master knows and never replaces a stored
// fact, whatever the venue table says; it only stores the instruments the master does not know yet.
func TestSyncMarketsPersistsOnlyForLiveRuns(t *testing.T) {
	eachBackend(t, func(t *testing.T, quest bool) {
		liveCatalog, db := newMemCatalog(t, quest, "")
		liveFeed := newMarketVenue("feed", "", stockAt("AAPL", "XNAS", 0.0001, "America/New_York"), stockAt("NVDA", "XNAS", 0.0001, "America/New_York"))
		liveBroker := newMarketVenue("brk", "", stockAt("AAPL", "XNAS", 0.01, ""))
		liveMarkets := &exgmarket.Markets{}
		liveMarkets.AddMarket(&exgmarket.MarketCtx{Label: "us_stock", Assets: []string{banexg.AssetStock}}, liveFeed, liveBroker)
		liveCatalog.BindMarkets(liveMarkets)
		liveCore := core.NewStateWith(core.WithMode(core.ModeLive), core.WithMode(core.ModeLive))
		reports, err := liveCatalog.SyncMarkets(context.Background(), liveMarkets, MarketSyncOptions{Core: liveCore, NowMS: 1000})
		if err != nil {
			t.Fatal(err)
		}
		data, broker := marketReport(reports, "us_stock", "data"), marketReport(reports, "us_stock", "broker")
		if data == nil || !data.Persisted || data.Authority || data.SyncReport != (SyncReport{Added: 2, Aliased: 2}) {
			t.Fatalf("live data sync = %+v", data)
		}
		if broker == nil || !broker.Persisted || !broker.Authority || broker.SyncReport != (SyncReport{Updated: 1, Aliased: 1}) {
			t.Fatalf("live broker sync = %+v", broker)
		}
		aapl := liveCatalog.Get("XNAS", "AAPL")
		if aapl == nil || aapl.Tick != 0.01 || aapl.TZ != "America/New_York" {
			t.Fatalf("stored AAPL = %+v, want the broker's tick and the data venue's calendar", aapl)
		}
		if len(db.live()) != 2 || len(db.liveAliases()) != 3 || len(db.Versions(aapl.ID)) != 2 {
			t.Fatalf("master after the live sync: %d instruments, %d aliases, %d AAPL versions",
				len(db.live()), len(db.liveAliases()), len(db.Versions(aapl.ID)))
		}
		nvda := liveCatalog.Get("XNAS", "NVDA")

		// the venues now report other facts and more instruments: the stored facts stay, the instruments the
		// master does not know are stored once (by whichever of these runs comes first)
		for name, state := range map[string]*core.State{
			"backtest": core.NewStateWith(core.WithMode(core.ModeBacktest)),
			"data":     core.NewStateWith(core.WithMode(core.ModeData)),
			"offline":  core.NewStateWith(core.WithMode(core.ModeLive), core.WithNetDisable(true)),
		} {
			t.Run(name, func(t *testing.T) {
				feed := newMarketVenue("feed", "", stockAt("AAPL", "XNAS", 0.5, "UTC"), stockAt("TSLA", "XNAS", 0.5, "UTC"))
				brk := newMarketVenue("brk", "", stockAt("AAPL", "XNAS", 0.25, ""), stockAt("MSFT", "XNAS", 0.25, ""))
				markets := &exgmarket.Markets{}
				market := markets.AddMarket(&exgmarket.MarketCtx{Label: "us_stock", Assets: []string{banexg.AssetStock}}, feed, brk)
				catalog := newMemCatalogOn(t, db, "")
				catalog.BindMarkets(markets)
				reports, err := catalog.SyncMarkets(context.Background(), markets, MarketSyncOptions{Core: state, NowMS: 5000})
				if err != nil {
					t.Fatal(err)
				}
				if len(reports) != 2 {
					t.Fatalf("reports = %d, want data and broker", len(reports))
				}
				for _, report := range reports {
					if report.Updated != 0 || report.Completed != 0 || report.Delisted != 0 || report.Relisted != 0 {
						t.Fatalf("%s run changed stored instruments for %s: %+v", name, report.Role, report)
					}
				}
				// the master was loaded: the stored facts, not the venue's, and no new version of them
				got := catalog.Get("XNAS", "AAPL")
				if got == nil || got.ID != aapl.ID || got.Tick != 0.01 || got.TZ != "America/New_York" {
					t.Fatalf("%s run did not load the stored AAPL: %+v", name, got)
				}
				if len(db.Versions(aapl.ID)) != 2 || len(db.Versions(nvda.ID)) != 1 {
					t.Fatalf("%s run rewrote stored instruments: AAPL %d versions, NVDA %d", name,
						len(db.Versions(aapl.ID)), len(db.Versions(nvda.ID)))
				}
				if catalog.Get("XNAS", "NVDA") == nil || catalog.ResolveVenue("brk", "AAPL") != got || catalog.MarketOf(got) != market {
					t.Fatalf("%s run did not load the stored instruments and aliases", name)
				}
				// what only the venue tables know is stored with the facts of the venue that lists it
				tsla, msft := catalog.Get("XNAS", "TSLA"), catalog.Get("XNAS", "MSFT")
				if tsla == nil || tsla.Tick != 0.5 || msft == nil || msft.Tick != 0.25 || catalog.SymbolCount() != 4 {
					t.Fatalf("%s run did not register the unknown instruments: %+v %+v (%d cached)", name, tsla, msft, catalog.SymbolCount())
				}
				if len(db.live()) != 4 || len(db.Versions(tsla.ID)) != 1 || len(db.Versions(msft.ID)) != 1 {
					t.Fatalf("%s run: master holds %d instruments", name, len(db.live()))
				}
			})
		}
		insWrites, aliasWrites := db.InsWrites, db.AliasWrites

		// a session that is itself offline does not write either, even in a live core
		t.Run("offline session", func(t *testing.T) {
			feed := newMarketVenue("feed", "", stockAt("AAPL", "XNAS", 0.5, "UTC"), stockAt("TSLA", "XNAS", 0.5, "UTC"))
			feed.offline = true
			markets := &exgmarket.Markets{}
			markets.AddMarket(&exgmarket.MarketCtx{Label: "us_stock"}, feed, nil)
			catalog := newMemCatalogOn(t, db, "")
			catalog.BindMarkets(markets)
			reports, err := catalog.SyncMarkets(context.Background(), markets, MarketSyncOptions{Core: liveCore, NowMS: 6000})
			if err != nil {
				t.Fatal(err)
			}
			if len(reports) != 1 || reports[0].Persisted || db.InsWrites != insWrites || db.AliasWrites != aliasWrites {
				t.Fatalf("offline session wrote the master: %+v", reports[0])
			}
			if catalog.Get("XNAS", "AAPL").Tick != 0.01 || catalog.Get("XNAS", "TSLA").Tick != 0.5 {
				t.Fatal("offline session changed stored facts from the venue table")
			}
		})

		// a live run does write the change
		t.Run("live", func(t *testing.T) {
			feed := newMarketVenue("feed", "", stockAt("AAPL", "XNAS", 0.0001, "America/New_York"), stockAt("NVDA", "XNAS", 0.0001, "America/New_York"),
				stockAt("AMZN", "XNAS", 0.0001, "America/New_York"))
			markets := &exgmarket.Markets{}
			markets.AddMarket(&exgmarket.MarketCtx{Label: "us_stock"}, feed, nil)
			catalog := newMemCatalogOn(t, db, "")
			catalog.BindMarkets(markets)
			reports, err := catalog.SyncMarkets(context.Background(), markets, MarketSyncOptions{Core: liveCore, NowMS: 7000})
			if err != nil {
				t.Fatal(err)
			}
			if len(reports) != 1 || !reports[0].Persisted || !reports[0].Authority || reports[0].Added != 1 {
				t.Fatalf("live sync = %+v, want AMZN added", reports[0])
			}
			if catalog.Get("XNAS", "AMZN") == nil || db.InsWrites <= insWrites {
				t.Fatal("the live sync did not store the new instrument")
			}
		})
	})
}
