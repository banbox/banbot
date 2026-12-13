package orm

import (
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/banbox/banbot/rule"
	"github.com/banbox/banbot/rule/profile"
	"github.com/banbox/banexg"
)

func newTestCatalog(t *testing.T, venue string, items ...*Instrument) *Catalog {
	t.Helper()
	c := NewCatalogWithAllocatorForVenue(NewSIDAllocatorForNamespace(""), venue)
	for _, item := range items {
		if err := c.CacheChecked(item); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

// multiVenueInstruments is one catalog's worth of instruments of several scopes: listed on an exchange (scope
// = MIC), scoped to a crypto venue, and custom.
func multiVenueInstruments() []*Instrument {
	return []*Instrument{
		{ID: 1, Scope: "XNAS", Symbol: "AAPL", Asset: banexg.AssetStock, Kind: KindSpot, Base: "AAPL", Quote: "USD", Settle: "USD", Tick: 0.01,
			CalendarID: "XNAS", TZ: "America/New_York"},
		{ID: 2, Scope: "binance", Symbol: "BTC/USDT", Kind: KindSpot, Base: "BTC", Quote: "USDT", Tick: 0.01},
		{ID: 3, Scope: "binance", Symbol: "BTC/USDT:USDT", Kind: KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT", Tick: 0.1},
		{ID: 4, Scope: "okx", Symbol: "BTC/USDT", Kind: KindSpot, Base: "BTC", Quote: "USDT", Tick: 0.1},
		{ID: 5, Scope: "XSGE", Symbol: "rb2601", Asset: banexg.AssetFuture, Kind: KindFuture, Base: "rb2601", Quote: "CNY", Settle: "CNY",
			Multiplier: 10, Tick: 1, Expiry: 1768460400000},
		{ID: 6, Scope: ScopeCustom, Symbol: "CPI_US", Asset: banexg.AssetIndex, Kind: KindSpot},
	}
}

func catalogSIDs(m map[int32]*Instrument) []int32 {
	ids := make([]int32, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// BySID is a slice index for every sid below catalogSIDIndexLimit, whatever order the sids arrive in, and a
// map lookup above it; Get finds the same snapshot by identity.
func TestCatalogLooksUpBySIDAcrossIndexGrowthAndMapFallback(t *testing.T) {
	c := newTestCatalog(t, "")
	huge := int32(catalogSIDIndexLimit + 7)
	sids := []int32{5000, 1, 255, 256, 300, catalogSIDIndexLimit - 1, catalogSIDIndexLimit, huge}
	for _, sid := range sids {
		if err := c.CacheChecked(&Instrument{ID: sid, Scope: "binance", Symbol: "S" + strconv.Itoa(int(sid)) + "/USDT"}); err != nil {
			t.Fatalf("sid %d: %v", sid, err)
		}
	}
	if len(c.sidIndex) != catalogSIDIndexLimit {
		t.Fatalf("sid index length = %d, want exactly the limit %d after caching sid limit-1", len(c.sidIndex), catalogSIDIndexLimit)
	}
	for _, sid := range sids {
		got := c.BySID(sid)
		if got == nil || got.ID != sid {
			t.Fatalf("BySID(%d) = %+v", sid, got)
		}
		inIndex := int(sid) < catalogSIDIndexLimit
		if inIndex && c.sidIndex[sid] != got {
			t.Fatalf("sid %d is not served from the slice index", sid)
		}
		if c.idSymbols[sid] != got {
			t.Fatalf("sid %d: index and map disagree", sid)
		}
		if byKey := c.Get(got.Scope, got.Symbol); byKey != got {
			t.Fatalf("Get(%s) = %+v, want the snapshot of sid %d", got.Key(), byKey, sid)
		}
		if got.Asset != banexg.AssetCrypto || got.Kind != KindSpot {
			t.Fatalf("cached snapshot was not normalized: %+v", got)
		}
	}
	for _, sid := range []int32{0, -1, 2, 4999, 5001, catalogSIDIndexLimit + 1} {
		if got := c.BySID(sid); got != nil {
			t.Fatalf("BySID(%d) = %+v, want nil", sid, got)
		}
	}
	if c.SymbolCount() != len(sids) || c.MaxSID() != huge {
		t.Fatalf("count=%d max=%d", c.SymbolCount(), c.MaxSID())
	}
	// an identity longer than the stack buffer of Get
	long := &Instrument{ID: 9, Scope: strings.Repeat("s", 80), Symbol: strings.Repeat("y", 200)}
	c.Cache(long)
	if got := c.Get(long.Scope, long.Symbol); got == nil || got.ID != 9 {
		t.Fatalf("long identity = %+v", got)
	}
	// rule sets above the index limit are cached too
	first, err := c.RuleSet(huge)
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := c.RuleSet(huge); again != first || c.ruleExtra[huge] != first {
		t.Fatal("rule set of a sid above the index limit is not cached")
	}
	c.forget(huge)
	c.forget(300)
	if c.BySID(huge) != nil || c.BySID(300) != nil || c.SymbolCount() != len(sids)-1 {
		t.Fatal("forget left the instrument reachable")
	}
	if _, err := c.RuleSet(huge); err == nil {
		t.Fatal("forgotten instrument still has rules")
	}
	var none *Catalog
	if none.BySID(1) != nil || none.Get("a", "b") != nil || none.ByAlias("a", "b") != nil || none.SymbolCount() != 0 {
		t.Fatal("nil catalog")
	}
}

// A source's code is an alias with a validity window: codes are renamed and reused, so the same code names
// different instruments at different times.
func TestCatalogResolvesAliasesAtTime(t *testing.T) {
	c := newTestCatalog(t, "",
		&Instrument{ID: 1, Scope: "XSHE", Symbol: "000022.SZ", Asset: banexg.AssetStock, Quote: "CNY"},
		&Instrument{ID: 2, Scope: "XSHE", Symbol: "001872.SZ", Asset: banexg.AssetStock, Quote: "CNY"},
		&Instrument{ID: 3, Scope: "XSHE", Symbol: "000022B.SZ", Asset: banexg.AssetStock, Quote: "CNY"})
	// cached out of order: lookups must not depend on it
	c.CacheAlias(&SymbolAlias{Sid: 3, Source: "tushare", RawID: "000022", StartMs: 5000})
	c.CacheAlias(&SymbolAlias{Sid: 1, Source: "tushare", RawID: "000022", StartMs: 0, EndMs: 2000})
	c.CacheAlias(&SymbolAlias{Sid: 2, Source: "tushare", RawID: "001872", StartMs: 2000})
	c.CacheAlias(&SymbolAlias{Sid: 1, Source: "wind", RawID: "000022", StartMs: 100, EndMs: 900})
	for _, tc := range []struct {
		source, raw string
		at          int64
		want        int32
	}{
		{"tushare", "000022", 0, 1}, {"tushare", "000022", 1999, 1},
		{"tushare", "000022", 2000, 0}, // the end is exclusive
		{"tushare", "000022", 4999, 0}, // nobody carried the code in between
		{"tushare", "000022", 5000, 3}, {"tushare", "000022", 1 << 50, 3},
		{"tushare", "001872", 1999, 0}, {"tushare", "001872", 2000, 2},
		{"wind", "000022", 99, 0}, {"wind", "000022", 100, 1}, {"wind", "000022", 900, 0},
		{"wind", "001872", 2000, 0}, {"nobody", "000022", 100, 0},
	} {
		var got int32
		if ins := c.ByAliasAt(tc.source, tc.raw, tc.at); ins != nil {
			got = ins.ID
		}
		if got != tc.want {
			t.Errorf("ByAliasAt(%s, %s, %d) = sid %d, want %d", tc.source, tc.raw, tc.at, got, tc.want)
		}
	}
	// now: the open-ended alias; when every alias has ended, the latest one
	if got := c.ByAlias("tushare", "000022"); got == nil || got.ID != 3 {
		t.Fatalf("current tushare alias = %+v, want sid 3", got)
	}
	if got := c.ByAlias("wind", "000022"); got == nil || got.ID != 1 {
		t.Fatalf("ended wind alias = %+v, want the latest (sid 1)", got)
	}
	if c.ByAlias("tushare", "nope") != nil || c.ByAlias("", "") != nil {
		t.Fatal("unknown alias resolved")
	}
	want := []*SymbolAlias{{Sid: 1, Source: "tushare", RawID: "000022", EndMs: 2000}, {Sid: 1, Source: "wind", RawID: "000022", StartMs: 100, EndMs: 900}}
	if got := c.Aliases(1); !reflect.DeepEqual(got, want) {
		t.Fatalf("Aliases(1) = %+v", got)
	}
	if len(c.Aliases(0)) != 4 {
		t.Fatalf("all aliases = %+v", c.Aliases(0))
	}
	if !c.hasAlias(want[0]) || c.hasAlias(&SymbolAlias{Sid: 1, Source: "tushare", RawID: "000022", EndMs: 2001}) {
		t.Fatal("hasAlias must compare the whole row")
	}
	// the returned rows are copies
	c.Aliases(1)[0].Sid = 99
	if got := c.ByAliasAt("tushare", "000022", 0); got == nil || got.ID != 1 {
		t.Fatal("Aliases leaked its rows")
	}
	// the same (source, raw id, start) is one row: caching it again replaces it and moves the venue membership
	c.CacheAlias(&SymbolAlias{Sid: 2, Source: "wind", RawID: "000022", StartMs: 100})
	if got := c.ByAlias("wind", "000022"); got == nil || got.ID != 2 {
		t.Fatalf("replaced alias = %+v", got)
	}
	if c.OnVenue(c.BySID(1), "wind") || !c.OnVenue(c.BySID(2), "wind") || len(c.Aliases(0)) != 4 {
		t.Fatal("replacing an alias left the old sid on the venue")
	}
	c.applyAlias(&SymbolAlias{Source: "wind", RawID: "000022", StartMs: 100}, true)
	if c.ByAlias("wind", "000022") != nil || c.OnVenue(c.BySID(2), "wind") || len(c.aliases) != 2 {
		t.Fatal("deleted alias still resolves")
	}
	// an alias of an instrument the catalog does not hold resolves to nothing
	c.CacheAlias(&SymbolAlias{Sid: 77, Source: "wind", RawID: "ghost"})
	if c.ByAlias("wind", "ghost") != nil {
		t.Fatal("alias of an unknown sid resolved")
	}
	c.SetAliases([]*SymbolAlias{{Sid: 2, Source: "tushare", RawID: "001872"}})
	if len(c.Aliases(0)) != 1 || c.ByAlias("tushare", "000022") != nil || c.ByAlias("tushare", "001872").ID != 2 {
		t.Fatal("SetAliases must replace every alias")
	}
}

// One catalog holds instruments of many scopes; a venue sees the ones scoped to it and the ones it has an alias
// for, under its own symbols.
func TestCatalogServesManyVenuesFromOneMaster(t *testing.T) {
	c := newTestCatalog(t, "alpaca", multiVenueInstruments()...)
	c.SetAliases([]*SymbolAlias{
		{Sid: 1, Source: "alpaca", RawID: "AAPL"},
		{Sid: 1, Source: "ibkr", RawID: "AAPL.NASDAQ"},
		{Sid: 5, Source: "ibkr", RawID: "RB.F2601"},
		{Sid: 5, Source: "china", RawID: "rb2601"},
		{Sid: 2, Source: "binance", RawID: "BTC/USDT"},
	})
	for _, tc := range []struct {
		venue, symbol string
		want          int32
	}{
		{"alpaca", "AAPL", 1}, {"ibkr", "AAPL.NASDAQ", 1}, {"ibkr", "AAPL", 0}, {"XNAS", "AAPL", 1},
		{"binance", "BTC/USDT", 2}, {"binance", "BTC/USDT:USDT", 3}, // no alias: scoped to the venue itself
		{"okx", "BTC/USDT", 4}, {"okx", "BTC/USDT:USDT", 0},
		{"ibkr", "RB.F2601", 5}, {"china", "rb2601", 5}, {"alpaca", "rb2601", 0},
		{ScopeCustom, "CPI_US", 6}, {"binance", "CPI_US", 0},
	} {
		var got int32
		if ins := c.ResolveVenue(tc.venue, tc.symbol); ins != nil {
			got = ins.ID
		}
		if got != tc.want {
			t.Errorf("ResolveVenue(%s, %s) = sid %d, want %d", tc.venue, tc.symbol, got, tc.want)
		}
	}
	if ins, err := c.Resolve("AAPL"); err != nil || ins.ID != 1 {
		t.Fatalf("Resolve on the default venue = %+v %v", ins, err)
	}
	if _, err := c.Resolve("BTC/USDT"); err == nil {
		t.Fatal("the default venue answered for an instrument of another venue")
	}
	if _, err := newTestCatalog(t, "", multiVenueInstruments()...).Resolve("AAPL"); err == nil {
		t.Fatal("a catalog without a default venue cannot Resolve")
	}
	okx := &fakeVenue{info: &banexg.ExgInfo{ID: "okx"}}
	if ins, err := c.ResolveExchange(okx, "BTC/USDT"); err != nil || ins.ID != 4 {
		t.Fatalf("ResolveExchange = %+v %v", ins, err)
	}
	if _, err := c.ResolveExchange(okx, "AAPL"); err == nil {
		t.Fatal("okx resolved an instrument it does not list")
	}
	if _, err := c.ResolveExchange(nil, "AAPL"); err == nil {
		t.Fatal("nil exchange accepted")
	}

	for _, tc := range []struct {
		venue, market string
		want          []int32
	}{
		{"", "", []int32{1, 2, 3, 4, 5, 6}},
		{"binance", "", []int32{2, 3}},
		{"binance", banexg.MarketSpot, []int32{2}},
		{"binance", banexg.MarketLinear, []int32{3}},
		{"binance", banexg.MarketInverse, nil},
		{"ibkr", "", []int32{1, 5}},
		{"ibkr", banexg.MarketLinear, []int32{5}},
		{"alpaca", "", []int32{1}},
		{"XNAS", "", []int32{1}},
		{"", banexg.MarketSpot, []int32{1, 2, 4, 6}},
		{"nobody", "", nil},
	} {
		got := catalogSIDs(c.ListSession(tc.venue, tc.market))
		if !slices.Equal(got, tc.want) {
			t.Errorf("ListSession(%q, %q) = %v, want %v", tc.venue, tc.market, got, tc.want)
		}
		if tc.market == "" {
			if n := c.MarketCount(tc.venue); n != len(tc.want) {
				t.Errorf("MarketCount(%q) = %d, want %d", tc.venue, n, len(tc.want))
			}
		}
	}
	// selectors pick by contract form, never by banexg market type
	for _, tc := range []struct {
		venue, selector string
		want            []int32
	}{
		{"binance", "", []int32{2, 3}},
		{"binance", KindSpot, []int32{2}},
		{"binance", KindPerp, []int32{3}},
		{"binance", "no_such", nil},
		{"", KindSpot, []int32{1, 2, 4, 6}},
	} {
		if got := catalogSIDs(c.SelectVenue(tc.venue, tc.selector)); !slices.Equal(got, tc.want) {
			t.Errorf("SelectVenue(%q, %q) = %v, want %v", tc.venue, tc.selector, got, tc.want)
		}
	}
	bySymbol := c.VenueSymbols("binance")
	if len(bySymbol) != 2 || bySymbol["BTC/USDT"].ID != 2 || bySymbol["BTC/USDT:USDT"].ID != 3 {
		t.Fatalf("VenueSymbols(binance) = %+v", bySymbol)
	}
	if got := c.VenueSymbols("ibkr"); len(got) != 2 || got["AAPL"] == nil {
		t.Fatalf("VenueSymbols(ibkr) = %+v (keyed by the instrument's symbol)", got)
	}

	aapl, rb, btc, cpi := c.BySID(1), c.BySID(5), c.BySID(2), c.BySID(6)
	for _, tc := range []struct {
		ins   *Instrument
		venue string
		want  bool
	}{
		{aapl, "alpaca", true}, {aapl, "ibkr", true}, {aapl, "XNAS", true}, {aapl, "binance", false}, {aapl, "", false},
		{rb, "china", true}, {rb, "alpaca", false}, {btc, "binance", true}, {btc, "okx", false}, {cpi, ScopeCustom, true},
		{nil, "binance", false},
	} {
		if got := c.OnVenue(tc.ins, tc.venue); got != tc.want {
			t.Errorf("OnVenue(%v, %q) = %v", tc.ins, tc.venue, got)
		}
	}
	// VenueOf: the default venue when it lists the instrument, else the first venue with an alias, else the scope
	if got := c.VenueOf(aapl); got != "alpaca" {
		t.Errorf("VenueOf(AAPL) = %q, want the default venue", got)
	}
	if got := c.VenueOf(rb); got != "china" {
		t.Errorf("VenueOf(rb) = %q, want the first aliasing venue", got)
	}
	if got := c.VenueOf(c.BySID(3)); got != "binance" {
		t.Errorf("VenueOf(perp without alias) = %q, want its scope", got)
	}
	if got := c.VenueOf(cpi); got != ScopeCustom {
		t.Errorf("VenueOf(custom) = %q", got)
	}
	ibkr := newTestCatalog(t, "ibkr", multiVenueInstruments()...)
	ibkr.SetAliases(c.Aliases(0))
	if got := ibkr.VenueOf(ibkr.BySID(1)); got != "ibkr" {
		t.Errorf("VenueOf(AAPL) on an ibkr catalog = %q", got)
	}
	scoped := newTestCatalog(t, "binance", multiVenueInstruments()...)
	if got := scoped.VenueOf(scoped.BySID(2)); got != "binance" {
		t.Errorf("VenueOf(instrument scoped to the default venue) = %q", got)
	}
	var none *Catalog
	if c.VenueOf(nil) != "" || none.VenueOf(aapl) != "XNAS" || none.OnVenue(aapl, "XNAS") || len(none.ListVenue("")) != 0 {
		t.Fatal("nil handling")
	}
	// SetInstruments replaces the instruments and drops the aliases
	if err := c.SetInstruments(multiVenueInstruments()[:2]); err != nil {
		t.Fatal(err)
	}
	if c.SymbolCount() != 2 || c.BySID(5) != nil || c.ByAlias("alpaca", "AAPL") != nil || c.OnVenue(c.BySID(1), "ibkr") {
		t.Fatal("SetInstruments kept old instruments or aliases")
	}
}

// publish replaces the current version of a sid; when the scope changed the identity key moves with it.
func TestCatalogPublishReplacesVersionAndMovesIdentity(t *testing.T) {
	c := newTestCatalog(t, "alpaca",
		&Instrument{ID: 1, Ver: 10, Scope: "alpaca", Symbol: "AAPL", Asset: banexg.AssetStock, Quote: "USD", Tick: 0.01},
		&Instrument{ID: 2, Ver: 10, Scope: "XNAS", Symbol: "MSFT", Asset: banexg.AssetStock, Quote: "USD", Tick: 0.01})
	c.CacheAlias(&SymbolAlias{Sid: 1, Source: "alpaca", RawID: "AAPL"})
	old := c.BySID(1)

	next := old.Clone()
	next.Ver, next.Tick = 20, 0.05
	if err := c.publish(next, old); err != nil {
		t.Fatal(err)
	}
	cur := c.BySID(1)
	if cur == old || cur == next || cur.Ver != 20 || cur.Tick != 0.05 || c.Get("alpaca", "AAPL") != cur {
		t.Fatalf("published version = %+v", cur)
	}
	if old.Ver != 10 || old.Tick != 0.01 {
		t.Fatal("publish changed the snapshot readers already hold")
	}
	next.Tick = 9
	if c.BySID(1).Tick != 0.05 {
		t.Fatal("the catalog shares the caller's instrument")
	}

	// the venue starts to report the listing exchange: same sid, new identity
	moved := cur.Clone()
	moved.Ver, moved.Scope = 30, "XNAS"
	if err := c.publish(moved, cur); err != nil {
		t.Fatal(err)
	}
	if got := c.Get("alpaca", "AAPL"); got != nil {
		t.Fatalf("old identity still resolves: %+v", got)
	}
	got := c.Get("XNAS", "AAPL")
	if got == nil || got.ID != 1 || got.Ver != 30 || c.BySID(1) != got || c.SymbolCount() != 2 {
		t.Fatalf("moved identity = %+v, count %d", got, c.SymbolCount())
	}
	// the venue still finds it under its own symbol
	if res, err := c.Resolve("AAPL"); err != nil || res != got {
		t.Fatalf("alias after the move = %+v %v", res, err)
	}
	if sid := c.SIDAllocator().reservedSID(instrumentKey("XNAS", "AAPL")); sid != 1 {
		t.Fatalf("moved identity reserved sid %d, want 1", sid)
	}
	// an identity that belongs to another sid cannot be taken over
	clash := got.Clone()
	clash.Symbol = "MSFT"
	if err := c.publish(clash, got); err == nil || !strings.Contains(err.Error(), "already belongs to sid 2") {
		t.Fatalf("identity clash = %v", err)
	}
	if c.Get("XNAS", "MSFT").ID != 2 || c.Get("XNAS", "AAPL").ID != 1 {
		t.Fatal("a rejected publish changed the catalog")
	}
	// a sid the catalog does not hold is simply cached
	if err := c.publish(&Instrument{ID: 9, Scope: "XNAS", Symbol: "NVDA"}, nil); err != nil || c.Get("XNAS", "NVDA").ID != 9 {
		t.Fatalf("publish of a new sid: %v", err)
	}
	if err := c.CacheChecked(&Instrument{ID: 9, Scope: "XNAS", Symbol: "AMD"}); err == nil || !strings.Contains(err.Error(), "already cached") {
		t.Fatalf("CacheChecked must not move an identity: %v", err)
	}
}

func TestCatalogRuleSetIsCachedPerVersion(t *testing.T) {
	c := newTestCatalog(t, "", multiVenueInstruments()...)
	c.SetRuleProfiles(nil, func(ins *Instrument) string { // the profile its market names, for the listed stock
		switch ins.Scope {
		case "XNAS":
			return "us_stock"
		case "XSGE":
			return "cn_future"
		}
		return DefaultRuleProfile(ins)
	})
	first, err := c.RuleSet(1)
	if err != nil {
		t.Fatal(err)
	}
	if first.Profile() != "us_stock" || first.TickAt(100) != 0.01 {
		t.Fatalf("AAPL rules: profile %s tick %v", first.Profile(), first.TickAt(100))
	}
	for i := 0; i < 3; i++ {
		if again, err := c.RuleSet(1); err != nil || again != first {
			t.Fatalf("second RuleSet call returned another pointer (%v)", err)
		}
	}
	if c.ruleSets[1] != first {
		t.Fatal("rule set is not cached beside the sid index")
	}
	other, err := c.RuleSet(3)
	if err != nil || other == first || other.Profile() != "crypto" {
		t.Fatalf("perp rules = %v %v", other, err)
	}
	// a new version invalidates the rule set of that sid only
	next := c.BySID(1).Clone()
	next.TickLadder = []rule.TickBand{{Upto: 1, Tick: 0.0001}, {Tick: 0.05}}
	if err := c.publish(next, nil); err != nil {
		t.Fatal(err)
	}
	if c.ruleSets[1] != nil {
		t.Fatal("publishing a version kept the old rule set")
	}
	second, err := c.RuleSet(1)
	if err != nil || second == first || second.TickAt(100) != 0.05 {
		t.Fatalf("rules after a new version: %v tick %v", err, second.TickAt(100))
	}
	if again, _ := c.RuleSet(3); again != other {
		t.Fatal("another sid lost its cached rule set")
	}
	if first.TickAt(100) != 0.01 {
		t.Fatal("a rule set handed out earlier changed")
	}
	// Cache (a reload of the same sid) invalidates as well
	c.Cache(c.BySID(3).Clone())
	if c.ruleSets[3] != nil {
		t.Fatal("re-caching an instrument kept its rule set")
	}

	if _, err := c.RuleSet(404); err == nil || !strings.Contains(err.Error(), "sid 404 is not in the instrument catalog") {
		t.Fatalf("unknown sid = %v", err)
	}
	if _, err := c.RuleSet(0); err == nil {
		t.Fatal("sid 0 has no rules")
	}
	var none *Catalog
	if _, err := none.RuleSet(1); err == nil {
		t.Fatal("nil catalog")
	}
	// a stock outside every market has no profile (the pricing currency is not a market)
	c.Cache(&Instrument{ID: 7, Scope: "XTKS", Symbol: "7203", Asset: banexg.AssetStock, Quote: "JPY", Settle: "JPY"})
	if _, err := c.RuleSet(7); err == nil || !strings.Contains(err.Error(), "no rule profile for instrument XTKS:7203") {
		t.Fatalf("instrument without a profile = %v", err)
	}
	// the warm-up reports every instrument without a profile (the JPY stock, the custom index without a
	// currency) and resolves the rest
	err = c.ResolveRules()
	if err == nil || !strings.Contains(err.Error(), "XTKS:7203") || !strings.Contains(err.Error(), "custom:CPI_US") ||
		strings.Contains(err.Error(), "AAPL") || strings.Contains(err.Error(), "binance") {
		t.Fatalf("ResolveRules = %v, want exactly the instruments without a profile", err)
	}
	for sid := int32(1); sid <= 5; sid++ {
		if c.ruleSets[sid] == nil {
			t.Fatalf("ResolveRules did not warm sid %d", sid)
		}
	}
}

func TestCatalogSetRuleProfilesUsesCustomProfileFunction(t *testing.T) {
	c := newTestCatalog(t, "", multiVenueInstruments()...)
	c.Cache(&Instrument{ID: 7, Scope: "XTKS", Symbol: "7203", Asset: banexg.AssetStock, Quote: "JPY", Settle: "JPY", Tick: 1})
	c.SetRuleProfiles(nil, func(ins *Instrument) string {
		if ins.Asset == banexg.AssetStock {
			return "us_stock"
		}
		return DefaultRuleProfile(ins)
	})
	before, err := c.RuleSet(1)
	if err != nil {
		t.Fatal(err)
	}
	resolver, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	var asked []string
	c.SetRuleProfiles(resolver, func(ins *Instrument) string {
		asked = append(asked, ins.Key())
		switch ins.Scope {
		case "XTKS":
			return "us_stock" // the caller's assignment for a market without a default
		case "XNAS":
			return "hk_stock"
		case "okx":
			return "no_such_profile"
		}
		return DefaultRuleProfile(ins)
	})
	if c.ruleSets[1] != nil {
		t.Fatal("SetRuleProfiles kept rule sets resolved under the old profiles")
	}
	jp, err := c.RuleSet(7)
	if err != nil || jp.Profile() != "us_stock" {
		t.Fatalf("custom profile for XTKS = %v %v", jp, err)
	}
	us, err := c.RuleSet(1)
	if err != nil || us == before || us.Profile() != "hk_stock" {
		t.Fatalf("custom profile for XNAS = %v %v", us, err)
	}
	if resolver.Lookup(rule.Key{Profile: "hk_stock", Scope: "XNAS", Symbol: "AAPL"}) != us {
		t.Fatal("the catalog did not resolve through the resolver it was given")
	}
	if _, err := c.RuleSet(4); err == nil || !strings.Contains(err.Error(), `unknown profile "no_such_profile"`) || !strings.Contains(err.Error(), "okx:BTC/USDT") {
		t.Fatalf("unknown profile = %v", err)
	}
	// cached: the profile function is asked once per version
	n := len(asked)
	if again, _ := c.RuleSet(7); again != jp || len(asked) != n {
		t.Fatal("a cached rule set asked the profile function again")
	}
	// nil keeps what is configured
	c.SetRuleProfiles(nil, nil)
	if again, err := c.RuleSet(7); err != nil || again.Profile() != "us_stock" {
		t.Fatalf("SetRuleProfiles(nil, nil) dropped the custom function: %v", err)
	}
	c.SetRuleProfiles(nil, DefaultRuleProfile)
	if _, err := c.RuleSet(7); err == nil {
		t.Fatal("the default profile function knows no stock profile: a stock's profile comes from its market")
	}
}

func TestDefaultRuleProfileTable(t *testing.T) {
	// The profile never depends on the pricing currency: a session-calendar market (A-share, CNY) and a US one
	// priced in the same currency family get no guess, and a 24x7 asset class gets its one profile.
	for _, tc := range []struct {
		name                       string
		asset, quote, settle, want string
	}{
		{"default asset is crypto", "", "USDT", "", "crypto"}, {"crypto", banexg.AssetCrypto, "USD", "BTC", "crypto"},
		{"forex", banexg.AssetForex, "USD", "USD", "forex"}, {"cfd", banexg.AssetCFD, "USD", "", "forex"},
		{"bond", banexg.AssetBond, "CNY", "CNY", "bond"},
		{"a-share quote CNY", banexg.AssetStock, "CNY", "CNY", ""}, {"hk stock", banexg.AssetStock, "HKD", "HKD", ""},
		{"us stock", banexg.AssetStock, "USD", "USD", ""}, {"etf", banexg.AssetETF, "CNY", "", ""},
		{"index", banexg.AssetIndex, "HKD", "", ""},
		{"cn future", banexg.AssetFuture, "CNY", "CNY", ""}, {"us future", banexg.AssetFuture, "USD", "USD", ""},
		{"unknown asset", "warrant", "USD", "USD", ""},
	} {
		if got := DefaultRuleProfile(&Instrument{Asset: tc.asset, Quote: tc.quote, Settle: tc.settle}); got != tc.want {
			t.Errorf("%s: DefaultRuleProfile(asset %q, quote %q, settle %q) = %q, want %q", tc.name, tc.asset, tc.quote, tc.settle, got, tc.want)
		}
	}
	if DefaultRuleProfile(nil) != "" {
		t.Fatal("nil instrument")
	}
	// every profile the table names is embedded
	resolver, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	known := resolver.Profiles()
	for _, name := range defaultRuleProfileAssets {
		if !slices.Contains(known, name) {
			t.Errorf("profile %q is not embedded", name)
		}
	}
}

func TestCatalogCalendarOf(t *testing.T) {
	c := newTestCatalog(t, "", multiVenueInstruments()...)
	if id, tz, ok := c.CalendarOf(1); !ok || id != "XNAS" || tz != "America/New_York" {
		t.Fatalf("CalendarOf(AAPL) = %q %q %v", id, tz, ok)
	}
	if id, tz, ok := c.CalendarOf(2); ok || id != "" || tz != "" {
		t.Fatalf("an instrument without a calendar = %q %q %v", id, tz, ok)
	}
	if _, _, ok := c.CalendarOf(404); ok {
		t.Fatal("unknown sid has a calendar")
	}
	next := c.BySID(2).Clone()
	next.CalendarID, next.TZ = "binance", "UTC"
	if err := c.publish(next, nil); err != nil {
		t.Fatal(err)
	}
	if id, tz, ok := c.CalendarOf(2); !ok || id != "binance" || tz != "UTC" {
		t.Fatalf("calendar after a new version = %q %q %v", id, tz, ok)
	}
	var none *Catalog
	if _, _, ok := none.CalendarOf(1); ok {
		t.Fatal("nil catalog")
	}
}
