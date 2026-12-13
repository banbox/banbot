package goods

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// pairVenue is a venue session with a fixed market table, the way a banexg adapter exposes one: LoadMarkets
// fills the adapter-owned market store and GetCurMarkets is the part of the session's market type. Any other
// exchange call panics (nil interface).
type pairVenue struct {
	banexg.Venue
	info  *banexg.ExgInfo
	base  *banexg.Exchange
	table banexg.MarketMap
	loads int
}

func newPairVenue(id, marketType string, markets ...*banexg.Market) *pairVenue {
	v := &pairVenue{info: &banexg.ExgInfo{ID: id, MarketType: marketType}, table: banexg.MarketMap{}}
	v.base = &banexg.Exchange{ExgInfo: v.info}
	for _, m := range markets {
		v.table[m.Symbol] = m
	}
	return v
}

func (v *pairVenue) Info() *banexg.ExgInfo    { return v.info }
func (v *pairVenue) GetExg() *banexg.Exchange { return v.base }
func (v *pairVenue) GetNetDisable() bool      { return false }
func (v *pairVenue) IsContract(marketType string) bool {
	return marketType == banexg.MarketLinear || marketType == banexg.MarketInverse
}

func (v *pairVenue) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	v.loads++
	v.base.MarketsLock.Lock()
	v.base.Markets = v.table
	v.base.MarketsLock.Unlock()
	return v.table, nil
}

func (v *pairVenue) GetCurMarkets() banexg.MarketMap {
	res := make(banexg.MarketMap, len(v.table))
	for symbol, m := range v.table {
		if v.info.MarketType == "" || m == nil || m.Type == "" || m.Type == v.info.MarketType {
			res[symbol] = m
		}
	}
	return res
}

func pairPrecision(amount, price float64) *banexg.Precision {
	return &banexg.Precision{Amount: amount, Price: price, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize}
}

func spotPair(symbol, base, quote string) *banexg.Market {
	return &banexg.Market{Symbol: symbol, Base: base, Quote: quote, Type: banexg.MarketSpot, Spot: true, Active: true,
		Taker: 0.001, Maker: 0.001, Precision: pairPrecision(1e-5, 0.01)}
}

func perpPair(symbol, base, quote string) *banexg.Market {
	return &banexg.Market{Symbol: symbol, Base: base, Quote: quote, Settle: quote, Type: banexg.MarketLinear, Swap: true,
		Contract: true, Linear: true, Active: true, ContractSize: 1, Taker: 0.0005, Maker: 0.0002, Product: base,
		Precision: pairPrecision(0.001, 0.1)}
}

// sharePair is a US share; mic is its listing exchange.
func sharePair(symbol, mic string, tick float64) *banexg.Market {
	return &banexg.Market{Symbol: symbol, Base: symbol, Quote: "USD", Settle: "USD", ExgReal: mic, Type: banexg.MarketSpot,
		Asset: banexg.AssetStock, Spot: true, Active: true, Precision: pairPrecision(1, tick), Stock: &banexg.StockSpec{LotSize: 1}}
}

// syncedCatalog is a storage-less catalog bound to markets with every venue's instruments registered.
func syncedCatalog(t *testing.T, markets *exgmarket.Markets) *ormCatalog.Catalog {
	t.Helper()
	catalog := ormCatalog.NewCatalogWithAllocator(nil)
	catalog.BindMarkets(markets)
	if _, err := catalog.SyncMarkets(context.Background(), markets, ormCatalog.MarketSyncOptions{}); err != nil {
		t.Fatal(err)
	}
	return catalog
}

type marketGroup struct {
	label string
	venue string
	pairs []string
}

func groupsOf(groups []*marketPairs) []marketGroup {
	res := make([]marketGroup, 0, len(groups))
	for _, group := range groups {
		res = append(res, marketGroup{group.deps.Market.Label, exgvenue.VenueID(group.deps.Exchange), group.pairs})
	}
	return res
}

// Pair selection walks the markets: every pair goes to the market it belongs to, and that market's part of the
// work is scoped to its own data venue. The end-to-end refresh over a stored instrument master is tested in
// orm/pair_refresh_markets_test.go (the in-memory master lives in orm's test helpers).
func TestRuntimeDepsSplitPairsByMarket(t *testing.T) {
	binance := newPairVenue("binance", banexg.MarketLinear,
		perpPair("BTC/USDT:USDT", "BTC", "USDT"), perpPair("ETH/USDT:USDT", "ETH", "USDT"), spotPair("BTC/USDT", "BTC", "USDT"))
	feed := newPairVenue("feed", "", sharePair("AAPL", "XNAS", 0.0001), sharePair("NVDA", "XNAS", 0.0001))
	broker := newPairVenue("brk", "", sharePair("AAPL", "XNAS", 0.01), sharePair("MSFT", "XNAS", 0.01))
	markets := &exgmarket.Markets{}
	crypto := markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, binance, binance)
	stocks := markets.AddMarket(&exgmarket.MarketCtx{Label: "us_stock", Assets: []string{banexg.AssetStock}}, feed, broker)
	catalog := syncedCatalog(t, markets)
	deps := &FilterContext{
		Env: &rtenv.Env{Core: &core.State{}, Symbols: catalog, Markets: markets},

		SkippedPairs: []download.SkippedPair{{Symbol: "OLD"}}}

	if deps.scoped() {
		t.Fatal("dependencies with markets only are not scoped to a venue")
	}
	scoped := deps.forMarket(stocks)
	if !scoped.scoped() || scoped.Market != stocks || scoped.Exchange != banexg.Venue(feed) || scoped.SkippedPairs != nil {
		t.Fatalf("forMarket = market %v venue %s skipped %v; want the market's data venue and a clean skip list",
			scoped.Market, exgvenue.VenueID(scoped.Exchange), scoped.SkippedPairs)
	}
	if deps.Exchange != nil || deps.Market != nil || len(deps.SkippedPairs) != 1 || scoped.Symbols != catalog || scoped.Markets != markets {
		t.Fatal("forMarket must scope a copy and leave the caller's dependencies alone")
	}

	groups, err := deps.splitByMarket([]string{"NVDA", "ETH/USDT:USDT", "AAPL", "BTC/USDT:USDT", "MSFT"})
	if err != nil {
		t.Fatal(err)
	}
	// markets in label order, pairs in input order; a share only the broker lists still belongs to the market
	want := []marketGroup{
		{"crypto", "binance", []string{"ETH/USDT:USDT", "BTC/USDT:USDT"}},
		{"us_stock", "feed", []string{"NVDA", "AAPL", "MSFT"}},
	}
	if got := groupsOf(groups); len(got) != 2 || got[0].label != want[0].label || got[0].venue != want[0].venue ||
		!slices.Equal(got[0].pairs, want[0].pairs) || got[1].label != want[1].label || got[1].venue != want[1].venue ||
		!slices.Equal(got[1].pairs, want[1].pairs) {
		t.Fatalf("groups = %+v, want %+v", got, want)
	}
	if groups[0].deps.Market != crypto || groups[1].deps.Market != stocks {
		t.Fatal("groups are not scoped to their markets")
	}
	// every market gets a group, also without pairs
	if groups, err = deps.splitByMarket(nil); err != nil || len(groups) != 2 || len(groups[0].pairs) != 0 || len(groups[1].pairs) != 0 {
		t.Fatalf("groups without pairs = %+v, %v", groupsOf(groups), err)
	}

	// eachMarket runs per market on its own venue and joins in market order
	var calls []string
	joined, err := deps.eachMarket([]string{"AAPL", "BTC/USDT:USDT", "NVDA"}, func(scoped *FilterContext, pairs []string) ([]string, *errs.Error) {
		calls = append(calls, scoped.Market.Label+"@"+exgvenue.VenueID(scoped.Exchange)+"="+strings.Join(pairs, ","))
		return pairs[:1], nil
	})
	if err != nil || !slices.Equal(joined, []string{"BTC/USDT:USDT", "AAPL"}) {
		t.Fatalf("eachMarket = %v, %v", joined, err)
	}
	if wantCalls := []string{"crypto@binance=BTC/USDT:USDT", "us_stock@feed=AAPL,NVDA"}; !slices.Equal(calls, wantCalls) {
		t.Fatalf("eachMarket calls = %v, want %v", calls, wantCalls)
	}
	// a market without pairs is not called
	calls = nil
	if _, err = deps.eachMarket([]string{"AAPL"}, func(scoped *FilterContext, pairs []string) ([]string, *errs.Error) {
		calls = append(calls, scoped.Market.Label)
		return pairs, nil
	}); err != nil || !slices.Equal(calls, []string{"us_stock"}) {
		t.Fatalf("eachMarket ran for %v, %v", calls, err)
	}
	failure := errs.NewMsg(core.ErrRunTime, "stop")
	if _, err = deps.eachMarket([]string{"AAPL"}, func(*FilterContext, []string) ([]string, *errs.Error) { return nil, failure }); err != failure {
		t.Fatalf("eachMarket error = %v, want the market's error", err)
	}

	// a pair no market knows; a spot symbol the linear market refuses
	for _, pair := range []string{"DOGE/USDT:USDT", "BTC/USDT"} {
		_, err = deps.splitByMarket([]string{"AAPL", pair})
		if err == nil || err.Code != core.ErrInvalidSymbol || !strings.Contains(err.Short(), pair+" is not an instrument of markets crypto, us_stock") {
			t.Fatalf("split with %s = %v", pair, err)
		}
	}
	// a pair of a market that is not part of this selection
	only := &exgmarket.Markets{}
	only.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, binance, binance)
	_, err = (&FilterContext{
		Env: &rtenv.Env{Symbols: catalog, Markets: only},
	}).splitByMarket([]string{"BTC/USDT:USDT", "AAPL"})
	if err == nil || err.Code != core.ErrInvalidSymbol || !strings.Contains(err.Short(), "AAPL belongs to market us_stock, which is not part of this pair selection") {
		t.Fatalf("pair of another market = %v", err)
	}
	// the catalog's markets serve dependencies that name none
	if groups, err = (&FilterContext{
		Env: &rtenv.Env{Symbols: catalog},
	}).splitByMarket([]string{"AAPL"}); err != nil || len(groups) != 2 || !slices.Equal(groups[1].pairs, []string{"AAPL"}) {
		t.Fatalf("split through the catalog's markets = %+v, %v", groupsOf(groups), err)
	}
	// no markets anywhere
	if _, err = (&FilterContext{
		Env: &rtenv.Env{Symbols: ormCatalog.NewCatalogWithAllocator(nil)},
	}).splitByMarket(nil); err == nil || err.Code != core.ErrExgNotInit {
		t.Fatalf("split without markets = %v, want ErrExgNotInit", err)
	}
}

func (v *pairVenue) AllMarkets() banexg.MarketMap { return v.GetExg().AllMarkets() }

func (v *pairVenue) CurrencyByCode(code string) *banexg.Currency {
	return v.GetExg().CurrencyByCode(code)
}
