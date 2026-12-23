package catalog

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
)

func syncVenue(t *testing.T, c *Catalog, v *ormtest.FakeVenue, opts SyncOptions) SyncReport {
	t.Helper()
	report, err := c.SyncVenue(context.Background(), v, opts)
	if err != nil {
		t.Fatalf("SyncVenue(%s): %v", v.InfoX.ID, err)
	}
	return *report
}

// A first sync stores every market with all its facts and the venue's alias; a second one writes nothing; a
// changed fact writes exactly one new version and keeps what the master owns.
func TestSyncVenueIsIncremental(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, db := newMemCatalog(t, quest, "binance")
		venue := ormtest.NewFakeVenue("binance", ormtest.CryptoSpotMarket("BTC/USDT", "BTC", "USDT"), ormtest.CryptoSpotMarket("ETH/USDT", "ETH", "USDT"),
			ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))

		report := syncVenue(t, c, venue, SyncOptions{NowMS: 1000})
		if report != (SyncReport{Added: 3, Aliased: 3}) {
			t.Fatalf("first sync = %+v, want three added and aliased", report)
		}
		if venue.Loads != 1 {
			t.Fatalf("the venue's markets were loaded %d times", venue.Loads)
		}
		if db.InsWrites != 3 || db.AliasWrites != 3 || c.SymbolCount() != 3 {
			t.Fatalf("first sync wrote %d instruments and %d aliases", db.InsWrites, db.AliasWrites)
		}
		seen := map[int32]bool{}
		for symbol := range venue.Markets {
			want := ormtest.WantInstrument(t, venue, symbol)
			got := c.Get("binance", symbol)
			if got == nil || got.ID <= 0 || got.Ver <= 0 || seen[got.ID] {
				t.Fatalf("%s after sync = %+v", symbol, got)
			}
			seen[got.ID] = true
			if !got.SameFacts(want) {
				t.Fatalf("%s: stored facts differ from the venue's\n got  %+v\n want %+v", symbol, got, want)
			}
			if alias := c.ByAlias("binance", symbol); alias != got {
				t.Fatalf("%s: venue alias resolves to %+v", symbol, alias)
			}
			if stored := db.Versions(got.ID); len(stored) != 1 || !orm.SameInstrument(stored[0].Ins, got) {
				t.Fatalf("%s: stored versions = %+v", symbol, stored)
			}
		}
		perp := c.Get("binance", "BTC/USDT:USDT")
		if perp.Kind != orm.KindPerp || perp.ListMs != 1567965300000 || perp.MaxLeverage != 125 || perp.Taker != 0.0005 {
			t.Fatalf("perp facts = %+v", perp)
		}
		if aliases := db.LiveAliases(); len(aliases) != 3 || aliases[0].Source != "binance" {
			t.Fatalf("stored aliases = %+v", aliases)
		}

		// nothing changed: nothing is written
		if report = syncVenue(t, c, venue, SyncOptions{NowMS: 2000}); report != (SyncReport{}) {
			t.Fatalf("unchanged sync = %+v", report)
		}
		if db.InsWrites != 3 || db.AliasWrites != 3 {
			t.Fatalf("unchanged sync wrote: instruments %d aliases %d", db.InsWrites, db.AliasWrites)
		}
		// nor by another runtime that loads the master first
		other := newMemCatalogOn(t, db, "binance")
		if report = syncVenue(t, other, venue, SyncOptions{NowMS: 2000}); report != (SyncReport{}) {
			t.Fatalf("unchanged sync of another runtime = %+v", report)
		}
		if db.InsWrites != 3 || db.AliasWrites != 3 || other.Get("binance", "BTC/USDT:USDT").ID != perp.ID {
			t.Fatalf("another runtime wrote: instruments %d aliases %d", db.InsWrites, db.AliasWrites)
		}

		// the master's own fields: a listing time found by the data layer and aggregation rules
		cq := memCatalogQueries(t, c)
		spot := c.Get("binance", "BTC/USDT")
		if err := cq.SetListMS(context.Background(), SetListMSParams{ID: spot.ID, ListMs: 1502942400000}); err != nil {
			t.Fatal(err)
		}
		if err := cq.SetAggRules(context.Background(), SetAggRulesParams{ID: spot.ID, AggRules: `{"price":"last"}`}); err != nil {
			t.Fatal(err)
		}
		writes := db.InsWrites
		// the venue changes one fact of one instrument
		venue.Markets["BTC/USDT"].Taker = 0.00075
		if report = syncVenue(t, c, venue, SyncOptions{NowMS: 3000}); report != (SyncReport{Updated: 1}) {
			t.Fatalf("sync after a fee change = %+v, want one update", report)
		}
		if db.InsWrites != writes+1 || db.AliasWrites != 3 {
			t.Fatalf("one changed fact wrote %d versions and %d aliases", db.InsWrites-writes, db.AliasWrites-3)
		}
		cur := c.Get("binance", "BTC/USDT")
		if cur.ID != spot.ID || cur.Taker != 0.00075 || cur.ListMs != 1502942400000 || cur.AggRules != `{"price":"last"}` || cur.Ver <= spot.Ver {
			t.Fatalf("updated instrument = %+v", cur)
		}
		if got := db.Versions(perp.ID); len(got) != 1 {
			t.Fatalf("an unchanged instrument got %d versions", len(got))
		}
		if report = syncVenue(t, c, venue, SyncOptions{NowMS: 4000}); report != (SyncReport{}) || db.InsWrites != writes+1 {
			t.Fatalf("sync after the update = %+v", report)
		}
		// without opts.Markets every sync asks the venue for its markets
		if venue.Loads != 5 {
			t.Fatalf("markets loaded %d times, want once per sync", venue.Loads)
		}
	})
}

func TestSyncVenueRejectsBadInput(t *testing.T) {
	c, db := newMemCatalog(t, false, "binance")
	if _, err := c.SyncVenue(context.Background(), nil, SyncOptions{}); err == nil {
		t.Fatal("nil venue accepted")
	}
	if _, err := c.SyncVenue(context.Background(), &ormtest.FakeVenue{}, SyncOptions{}); err == nil {
		t.Fatal("venue without info accepted")
	}
	var none *Catalog
	if _, err := none.SyncVenue(context.Background(), ormtest.NewFakeVenue("binance"), SyncOptions{}); err == nil {
		t.Fatal("nil catalog accepted")
	}
	bad := ormtest.NewFakeVenue("binance")
	bad.Markets["X"] = &banexg.Market{}
	if _, err := c.SyncVenue(context.Background(), bad, SyncOptions{}); err == nil {
		t.Fatal("market without a symbol accepted")
	}
	if db.InsWrites != 0 || db.AliasWrites != 0 {
		t.Fatal("a rejected sync wrote")
	}
}

// Instruments the venue stopped listing get a delist time; one that is tradable again loses it (issue #137);
// instruments outside the synced subset (Covers) and of other venues are not judged.
func TestSyncVenueDelistsRelistsAndRespectsCovers(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, db := newMemCatalog(t, quest, "binance")
		btc, eth := ormtest.CryptoSpotMarket("BTC/USDT", "BTC", "USDT"), ormtest.CryptoSpotMarket("ETH/USDT", "ETH", "USDT")
		perp := ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT")
		venue := ormtest.NewFakeVenue("binance", btc, eth, perp)
		syncVenue(t, c, venue, SyncOptions{NowMS: 1000})
		syncVenue(t, c, ormtest.NewFakeVenue("okx", ormtest.CryptoSpotMarket("ETH/USDT", "ETH", "USDT")), SyncOptions{NowMS: 1000})
		ethID, perpID, okxID := c.Get("binance", "ETH/USDT").ID, c.Get("binance", "BTC/USDT:USDT").ID, c.Get("okx", "ETH/USDT").ID
		writes := db.InsWrites
		spotOnly := func(ins *orm.Instrument) bool { return ins.Kind == orm.KindSpot }

		// the spot table no longer has ETH; the contract is not part of that table
		report := syncVenue(t, c, venue, SyncOptions{Markets: banexg.MarketMap{"BTC/USDT": btc}, Covers: spotOnly, NowMS: 5000})
		if report != (SyncReport{Delisted: 1}) {
			t.Fatalf("sync of the spot subset = %+v, want one delisting", report)
		}
		if got := c.BySID(ethID); got.DelistMs != 5000 {
			t.Fatalf("missing instrument = %+v, want delisted at 5000", got)
		}
		if got := c.BySID(perpID); got.DelistMs != 0 || len(db.Versions(perpID)) != 1 {
			t.Fatalf("instrument outside the synced subset was touched: %+v", got)
		}
		if got := c.BySID(okxID); got.DelistMs != 0 || len(db.Versions(okxID)) != 1 {
			t.Fatalf("instrument of another venue was touched: %+v", got)
		}
		if got := c.Get("binance", "BTC/USDT"); got.DelistMs != 0 {
			t.Fatalf("listed instrument was delisted: %+v", got)
		}
		if db.InsWrites != writes+1 {
			t.Fatalf("delisting wrote %d versions", db.InsWrites-writes)
		}
		// again: the delist time is kept, not rewritten with the new clock
		if report = syncVenue(t, c, venue, SyncOptions{Markets: banexg.MarketMap{"BTC/USDT": btc}, Covers: spotOnly, NowMS: 6000}); report != (SyncReport{}) {
			t.Fatalf("second sync of the subset = %+v", report)
		}
		if got := c.BySID(ethID); got.DelistMs != 5000 || db.InsWrites != writes+1 {
			t.Fatalf("delist time was rewritten: %+v", got)
		}

		// listed again but not tradable: the mark stays
		eth.Active = false
		if report = syncVenue(t, c, venue, SyncOptions{Markets: banexg.MarketMap{"BTC/USDT": btc, "ETH/USDT": eth}, Covers: spotOnly, NowMS: 7000}); report.Relisted != 0 || report.Delisted != 0 {
			t.Fatalf("inactive market = %+v", report)
		}
		if got := c.BySID(ethID); got.DelistMs != 5000 {
			t.Fatalf("inactive market cleared the delist time: %+v", got)
		}
		// tradable again: the stale delist time is cleared (#137)
		eth.Active = true
		before := db.InsWrites
		report = syncVenue(t, c, venue, SyncOptions{Markets: banexg.MarketMap{"BTC/USDT": btc, "ETH/USDT": eth}, Covers: spotOnly, NowMS: 8000})
		if report.Relisted != 1 || report.Delisted != 0 {
			t.Fatalf("relisting sync = %+v, want one relisting", report)
		}
		if got := c.BySID(ethID); got.DelistMs != 0 || got.Status != "" {
			t.Fatalf("relisted instrument = %+v", got)
		}
		// the stored current version agrees with the catalog
		stored := db.Versions(ethID)
		if last := stored[len(stored)-1]; last.Deleted || last.Ins.DelistMs != 0 || !orm.SameInstrument(last.Ins, c.BySID(ethID)) {
			t.Fatalf("stored relisting = %+v", last.Ins)
		}
		if db.InsWrites == before {
			t.Fatal("relisting was not stored")
		}

		// without Covers the table is authoritative for every instrument of the venue: nil = all
		report = syncVenue(t, c, venue, SyncOptions{Markets: banexg.MarketMap{"BTC/USDT": btc, "ETH/USDT": eth}, NowMS: 9000})
		if report != (SyncReport{Delisted: 1}) || c.BySID(perpID).DelistMs != 9000 {
			t.Fatalf("full-venue sync without the contract = %+v, perp %+v", report, c.BySID(perpID))
		}
		if got := c.BySID(okxID); got.DelistMs != 0 {
			t.Fatalf("instrument of another venue was delisted: %+v", got)
		}
		// a dated contract carries its expiry as delist time from the venue: a sync does not clear it
		dated := ormtest.CryptoPerpMarket("BTC/USDT:USDT-260327", "BTC", "USDT")
		dated.Swap, dated.Future, dated.Expiry = false, true, 1774598400000
		all := ormtest.NewFakeVenue("binance", btc, eth, perp, dated)
		syncVenue(t, c, all, SyncOptions{NowMS: 10000})
		if got := c.Get("binance", "BTC/USDT:USDT-260327"); got == nil || got.Kind != orm.KindFuture || got.DelistMs != 1774598400000 {
			t.Fatalf("dated contract = %+v", got)
		}
		if report = syncVenue(t, c, all, SyncOptions{NowMS: 11000}); report != (SyncReport{}) {
			t.Fatalf("sync with a dated contract = %+v", report)
		}
		if got := c.BySID(perpID); got.DelistMs != 0 {
			t.Fatalf("the perpetual was not relisted by the full table: %+v", got)
		}
	})
}

// The same listed instrument reported by two venues is one instrument: scope is the listing MIC, each venue
// contributes an alias.
func TestSyncVenueSharesListedInstrumentAcrossVenues(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, db := newMemCatalog(t, quest, "alpaca")
		alpaca := ormtest.NewFakeVenue("alpaca", ormtest.ListedStockMarket("AAPL", "XNAS", 0.01), ormtest.ListedStockMarket("MSFT", "XNAS", 0.01))
		ibkr := ormtest.NewFakeVenue("ibkr", ormtest.ListedStockMarket("AAPL", "XNAS", 0.01), ormtest.ListedStockMarket("IBM", "XNYS", 0.01))

		if report := syncVenue(t, c, alpaca, SyncOptions{NowMS: 1000}); report != (SyncReport{Added: 2, Aliased: 2}) {
			t.Fatalf("alpaca sync = %+v", report)
		}
		aapl := c.Get("XNAS", "AAPL")
		if aapl == nil || aapl.Scope != "XNAS" || c.Get("alpaca", "AAPL") != nil {
			t.Fatalf("listed instrument is not scoped to its MIC: %+v", aapl)
		}
		report := syncVenue(t, c, ibkr, SyncOptions{NowMS: 2000})
		if report != (SyncReport{Added: 1, Aliased: 2}) {
			t.Fatalf("ibkr sync = %+v, want only IBM added and two aliases", report)
		}
		if got := c.ResolveVenue("ibkr", "AAPL"); got == nil || got.ID != aapl.ID {
			t.Fatalf("ibkr resolves AAPL to %+v, want sid %d", got, aapl.ID)
		}
		if got := c.ResolveVenue("alpaca", "AAPL"); got == nil || got.ID != aapl.ID {
			t.Fatalf("alpaca resolves AAPL to %+v", got)
		}
		want := []*orm.SymbolAlias{{Sid: aapl.ID, Source: "alpaca", RawID: "AAPL"}, {Sid: aapl.ID, Source: "ibkr", RawID: "AAPL"}}
		if got := c.Aliases(aapl.ID); !reflect.DeepEqual(got, want) {
			t.Fatalf("aliases of the shared instrument = %+v", got)
		}
		if live := db.Live(); len(live) != 3 || db.InsWrites != 3 || len(db.Versions(aapl.ID)) != 1 {
			t.Fatalf("master holds %d instruments after two venues (writes %d)", len(live), db.InsWrites)
		}
		if !c.OnVenue(aapl, "alpaca") || !c.OnVenue(aapl, "ibkr") || c.OnVenue(c.Get("XNAS", "MSFT"), "ibkr") || c.OnVenue(c.Get("XNYS", "IBM"), "alpaca") {
			t.Fatal("venue membership is wrong")
		}
		if got := ormtest.CatalogSIDs(c.ListVenue("ibkr")); len(got) != 2 {
			t.Fatalf("ibkr lists %v", got)
		}
		// a venue that stops listing the shared instrument delists it for nobody else to notice silently:
		// only its own table is judged, and the instrument stays aliased
		// (the delist time is a fact of the instrument, so it is reported)
		if report = syncVenue(t, c, ibkr, SyncOptions{NowMS: 3000}); report != (SyncReport{}) {
			t.Fatalf("unchanged ibkr sync = %+v", report)
		}

		// a second runtime that knows nothing yet finds the stored instrument by its identity
		fresh := newMemCatalogOn(t, db, "ibkr")
		if report = syncVenue(t, fresh, ibkr, SyncOptions{NowMS: 4000}); report != (SyncReport{}) {
			t.Fatalf("sync of a fresh runtime = %+v, want nothing to do", report)
		}
		if got, err := fresh.Resolve("AAPL"); err != nil || got.ID != aapl.ID {
			t.Fatalf("fresh runtime resolves AAPL to %+v %v", got, err)
		}
		if db.InsWrites != 3 || len(db.LiveAliases()) != 4 {
			t.Fatalf("fresh runtime wrote: instruments %d, aliases %+v", db.InsWrites, db.LiveAliases())
		}
	})
}

// A runtime whose catalog already holds other venues syncs a venue whose instruments are stored but not
// loaded: the stored sids are found, nothing is duplicated.
func TestSyncVenueFindsStoredInstrumentsFromALoadedCatalog(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, db := newMemCatalog(t, quest, "alpaca")
		syncVenue(t, c, ormtest.NewFakeVenue("alpaca", ormtest.ListedStockMarket("AAPL", "XNAS", 0.01)), SyncOptions{NowMS: 1000})
		aapl := c.Get("XNAS", "AAPL")

		busy := newMemCatalogOn(t, db, "binance")
		syncVenue(t, busy, ormtest.NewFakeVenue("binance", ormtest.CryptoSpotMarket("BTC/USDT", "BTC", "USDT")), SyncOptions{NowMS: 2000})
		if busy.BySID(aapl.ID) != nil {
			t.Fatal("precondition: the busy catalog must not hold the XNAS instrument yet")
		}
		writes := db.InsWrites
		report := syncVenue(t, busy, ormtest.NewFakeVenue("ibkr", ormtest.ListedStockMarket("AAPL", "XNAS", 0.01)), SyncOptions{NowMS: 3000})
		if report != (SyncReport{Aliased: 1}) {
			t.Fatalf("sync of a stored instrument = %+v, want only the new alias", report)
		}
		if got := busy.Get("XNAS", "AAPL"); got == nil || got.ID != aapl.ID {
			t.Fatalf("stored instrument = %+v, want sid %d", got, aapl.ID)
		}
		if db.InsWrites != writes || len(db.Live()) != 2 {
			t.Fatalf("a stored instrument was written again: %d writes, %d instruments", db.InsWrites-writes, len(db.Live()))
		}
	})
}

// A venue that is not the authority for rules (a data vendor beside a broker) contributes identity only.
func TestSyncVenueKeepFacts(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, db := newMemCatalog(t, quest, "alpaca")
		syncVenue(t, c, ormtest.NewFakeVenue("alpaca", ormtest.ListedStockMarket("AAPL", "XNAS", 0.01)), SyncOptions{NowMS: 1000})
		aapl := c.Get("XNAS", "AAPL")
		// the vendor reports another tick for the known instrument and knows one more
		vendor := ormtest.NewFakeVenue("polygon", ormtest.ListedStockMarket("AAPL", "XNAS", 0.0001), ormtest.ListedStockMarket("NVDA", "XNAS", 0.0001))

		report := syncVenue(t, c, vendor, SyncOptions{KeepFacts: true, NowMS: 2000})
		if report != (SyncReport{Added: 1, Aliased: 2}) {
			t.Fatalf("KeepFacts sync = %+v", report)
		}
		if got := c.BySID(aapl.ID); !orm.SameInstrument(got, aapl) || got.Ver != aapl.Ver || got.Tick != 0.01 || len(db.Versions(aapl.ID)) != 1 {
			t.Fatalf("KeepFacts rewrote a known instrument: %+v", got)
		}
		nvda := c.Get("XNAS", "NVDA")
		if nvda == nil || nvda.Tick != 0.0001 || !nvda.SameFacts(ormtest.WantInstrument(t, vendor, "NVDA")) {
			t.Fatalf("a new instrument must carry the vendor's facts: %+v", nvda)
		}
		if c.ByAlias("polygon", "AAPL").ID != aapl.ID {
			t.Fatal("vendor alias missing")
		}
		// listing state is still the venue's to report
		delete(vendor.Markets, "NVDA")
		if report = syncVenue(t, c, vendor, SyncOptions{KeepFacts: true, NowMS: 3000}); report != (SyncReport{Delisted: 1}) {
			t.Fatalf("KeepFacts sync after a delisting = %+v", report)
		}
		if c.BySID(nvda.ID).DelistMs != 3000 || c.BySID(aapl.ID).Tick != 0.01 {
			t.Fatalf("delisting under KeepFacts: %+v", c.BySID(nvda.ID))
		}
		// without KeepFacts the venue's facts win
		writes := db.InsWrites
		vendor.Markets["NVDA"] = ormtest.ListedStockMarket("NVDA", "XNAS", 0.0001)
		if report = syncVenue(t, c, vendor, SyncOptions{NowMS: 4000}); report.Updated != 1 || report.Relisted != 1 {
			t.Fatalf("authoritative sync = %+v, want AAPL updated and NVDA relisted", report)
		}
		if c.BySID(aapl.ID).Tick != 0.0001 || db.InsWrites != writes+2 {
			t.Fatalf("authoritative sync: tick %v, %d versions", c.BySID(aapl.ID).Tick, db.InsWrites-writes)
		}
	})
}

// An instrument stored under the venue's own scope (a migrated row, or a venue that did not report the
// listing exchange) keeps its sid when the venue starts to report a MIC: it is found through the venue's alias
// and re-scoped as a new version.
func TestSyncVenueRescopesInstrumentThroughVenueAlias(t *testing.T) {
	for _, preloaded := range []bool{false, true} {
		name := "fresh catalog"
		if preloaded {
			name = "catalog holding another venue"
		}
		t.Run(name, func(t *testing.T) {
			ormtest.EachBackend(t, func(t *testing.T, quest bool) {
				c, db := newMemCatalog(t, quest, "alpaca")
				// what the migration leaves: identity and listing times, no facts, the venue alias
				db.Seed(&orm.Instrument{ID: 7, Scope: "alpaca", Symbol: "AAPL", ListMs: 345600000, AggRules: `{"price":"last"}`},
					&orm.Instrument{ID: 8, Scope: "binance", Symbol: "BTC/USDT"})
				db.SeedAliases(orm.SymbolAlias{Sid: 7, Source: "alpaca", RawID: "AAPL"}, orm.SymbolAlias{Sid: 8, Source: "binance", RawID: "BTC/USDT"})
				if preloaded {
					if err := memCatalogQueries(t, c).LoadVenue(context.Background(), "binance"); err != nil {
						t.Fatal(err)
					}
					if c.SymbolCount() != 1 || c.BySID(7) != nil {
						t.Fatal("precondition: only the other venue is loaded")
					}
				}
				venue := ormtest.NewFakeVenue("alpaca", ormtest.ListedStockMarket("AAPL", "XNAS", 0.01))

				report := syncVenue(t, c, venue, SyncOptions{NowMS: 1000})
				if report != (SyncReport{Updated: 1}) {
					t.Fatalf("re-scoping sync = %+v, want one updated instrument and nothing added", report)
				}
				got := c.BySID(7)
				if got == nil || got.Scope != "XNAS" || got.Asset != banexg.AssetStock || got.Tick != 0.01 || got.Quote != "USD" {
					t.Fatalf("re-scoped instrument = %+v", got)
				}
				if got.ListMs != 345600000 || got.AggRules != `{"price":"last"}` {
					t.Fatalf("re-scoping lost the master's own fields: %+v", got)
				}
				if c.Get("alpaca", "AAPL") != nil || c.Get("XNAS", "AAPL") != got {
					t.Fatal("the identity did not move with the scope")
				}
				if res, err := c.Resolve("AAPL"); err != nil || res != got {
					t.Fatalf("the venue no longer finds its instrument: %+v %v", res, err)
				}
				vers := db.Versions(7)
				if len(vers) != 2 || vers[0].Ins.Scope != "alpaca" || vers[1].Ins.Scope != "XNAS" || vers[1].Deleted {
					t.Fatalf("versions of the re-scoped sid = %+v", vers)
				}
				live := db.Live()
				if len(live) != 2 || db.InsWrites != 1 || db.AliasWrites != 0 {
					t.Fatalf("re-scoping created instruments or aliases: %d live, %d versions, %d aliases written", len(live), db.InsWrites, db.AliasWrites)
				}
				if report = syncVenue(t, c, venue, SyncOptions{NowMS: 2000}); report != (SyncReport{}) {
					t.Fatalf("sync after re-scoping = %+v", report)
				}
				// another venue reporting the same listed instrument now shares the sid
				if report = syncVenue(t, c, ormtest.NewFakeVenue("ibkr", ormtest.ListedStockMarket("AAPL", "XNAS", 0.01)), SyncOptions{NowMS: 3000}); report != (SyncReport{Aliased: 1}) {
					t.Fatalf("second venue after re-scoping = %+v", report)
				}
				if c.ResolveVenue("ibkr", "AAPL").ID != 7 {
					t.Fatal("second venue got another sid")
				}
			})
		})
	}
}

// ensureVenueInstruments registers what a runtime needs: unknown instruments are stored with all facts, every
// one gets the venue alias, and facts of known instruments are refreshed in the catalog only.
func TestEnsureVenueInstrumentsRegistersWithoutRewritingTheMaster(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, db := newMemCatalog(t, quest, "binance")
		venue := ormtest.NewFakeVenue("binance", ormtest.CryptoSpotMarket("BTC/USDT", "BTC", "USDT"), ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
		build := func() []*orm.Instrument {
			return []*orm.Instrument{ormtest.WantInstrument(t, venue, "BTC/USDT"), ormtest.WantInstrument(t, venue, "BTC/USDT:USDT")}
		}
		wants := build()
		if err := c.EnsureVenueInstruments(context.Background(), "binance", wants); err != nil {
			t.Fatal(err)
		}
		if db.InsWrites != 2 || db.AliasWrites != 2 {
			t.Fatalf("first registration wrote %d instruments and %d aliases", db.InsWrites, db.AliasWrites)
		}
		for i, want := range build() {
			got := c.Get("binance", want.Symbol)
			if got == nil || !got.SameFacts(want) {
				t.Fatalf("%s registered with facts %+v, want %+v", want.Symbol, got, want)
			}
			// the caller's element became the catalog's snapshot
			if wants[i].ID != got.ID || wants[i].Ver != got.Ver || !orm.SameInstrument(wants[i], got) || wants[i] == got {
				t.Fatalf("wants[%d] = %+v, want a copy of the catalog snapshot %+v", i, wants[i], got)
			}
			if c.ByAlias("binance", want.Symbol) != got {
				t.Fatalf("%s has no venue alias", want.Symbol)
			}
		}
		spotID := wants[0].ID

		// again: nothing to write
		if err := c.EnsureVenueInstruments(context.Background(), "binance", build()); err != nil {
			t.Fatal(err)
		}
		if db.InsWrites != 2 || db.AliasWrites != 2 {
			t.Fatalf("second registration wrote: instruments %d aliases %d", db.InsWrites, db.AliasWrites)
		}
		// a fact differs (a historical market snapshot in a back-test): the catalog serves it, the master is not rewritten
		venue.Markets["BTC/USDT"].Taker = 0.002
		wants = build()
		if err := c.EnsureVenueInstruments(context.Background(), "binance", wants); err != nil {
			t.Fatal(err)
		}
		if got := c.BySID(spotID); got.Taker != 0.002 || wants[0].Taker != 0.002 || wants[0].ID != spotID {
			t.Fatalf("catalog was not refreshed: %+v", got)
		}
		if db.InsWrites != 2 || len(db.Versions(spotID)) != 1 || db.Versions(spotID)[0].Ins.Taker != 0.001 {
			t.Fatalf("registration rewrote the master: %d writes", db.InsWrites)
		}

		// another runtime loads the master: same sids, no writes
		other := newMemCatalogOn(t, db, "binance")
		venue.Markets["BTC/USDT"].Taker = 0.001
		wants = build()
		if err := other.EnsureVenueInstruments(context.Background(), "binance", wants); err != nil {
			t.Fatal(err)
		}
		if wants[0].ID != spotID || db.InsWrites != 2 || db.AliasWrites != 2 || other.SymbolCount() != 2 {
			t.Fatalf("another runtime: sid %d, writes %d/%d", wants[0].ID, db.InsWrites, db.AliasWrites)
		}
	})
}

// An instrument the venue's alias already resolves keeps its sid in a runtime even when the venue now reports
// another scope for it.
func TestEnsureVenueInstrumentsKeepsSIDOfAliasedInstrument(t *testing.T) {
	for _, preloaded := range []bool{false, true} {
		name := "fresh catalog"
		if preloaded {
			name = "catalog holding another venue"
		}
		t.Run(name, func(t *testing.T) {
			ormtest.EachBackend(t, func(t *testing.T, quest bool) {
				c, db := newMemCatalog(t, quest, "alpaca")
				db.Seed(&orm.Instrument{ID: 7, Scope: "alpaca", Symbol: "AAPL", ListMs: 345600000}, &orm.Instrument{ID: 8, Scope: "binance", Symbol: "BTC/USDT"})
				db.SeedAliases(orm.SymbolAlias{Sid: 7, Source: "alpaca", RawID: "AAPL"}, orm.SymbolAlias{Sid: 8, Source: "binance", RawID: "BTC/USDT"})
				if preloaded {
					if err := memCatalogQueries(t, c).LoadVenue(context.Background(), "binance"); err != nil {
						t.Fatal(err)
					}
				}
				venue := ormtest.NewFakeVenue("alpaca", ormtest.ListedStockMarket("AAPL", "XNAS", 0.01), ormtest.ListedStockMarket("MSFT", "XNAS", 0.01))
				wants := []*orm.Instrument{ormtest.WantInstrument(t, venue, "AAPL"), ormtest.WantInstrument(t, venue, "MSFT")}
				if err := c.EnsureVenueInstruments(context.Background(), "alpaca", wants); err != nil {
					t.Fatal(err)
				}
				if wants[0].ID != 7 || wants[0].Scope != "XNAS" || wants[0].ListMs != 345600000 || c.Get("XNAS", "AAPL") == nil || c.Get("XNAS", "AAPL").ID != 7 {
					t.Fatalf("aliased instrument = %+v, want sid 7 re-scoped in the catalog", wants[0])
				}
				if wants[1].ID <= 8 || wants[1].Scope != "XNAS" {
					t.Fatalf("new instrument = %+v", wants[1])
				}
				// only the new instrument and its alias were stored; the stored version of sid 7 is untouched
				if db.InsWrites != 1 || db.AliasWrites != 1 || len(db.Versions(7)) != 1 || len(db.Live()) != 3 {
					t.Fatalf("writes: %d instruments, %d aliases, %d live", db.InsWrites, db.AliasWrites, len(db.Live()))
				}
			})
		})
	}
}

// Custom and abstract instruments: registered once, idempotent, versioned when their facts change.
func TestCatalogRegisterCustomInstruments(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, db := newMemCatalog(t, quest, "binance")
		ctx := context.Background()
		cpi := &orm.Instrument{ID: 99, Ver: 5, Symbol: "CPI_US", Asset: banexg.AssetIndex, CalendarID: "us_macro", TZ: "America/New_York"}
		basket := &orm.Instrument{Scope: "research", Symbol: "BASKET_1", Quote: "USDT"}

		out, err := c.Register(ctx, cpi, basket)
		if err != nil {
			t.Fatal(err)
		}
		if len(out) != 2 || out[0].Scope != orm.ScopeCustom || out[0].Symbol != "CPI_US" || out[0].ID <= 0 || out[0].ID == 99 || out[0].Asset != banexg.AssetIndex {
			t.Fatalf("registered custom instrument = %+v", out[0])
		}
		if out[1].Scope != "research" || out[1].ID == out[0].ID || out[1].Asset != banexg.AssetCrypto || out[1].Kind != orm.KindSpot {
			t.Fatalf("registered instrument with a scope = %+v", out[1])
		}
		if cpi.ID != 99 || cpi.Ver != 5 || cpi.Scope != "" {
			t.Fatalf("Register changed the caller's instrument: %+v", cpi)
		}
		if c.Get(orm.ScopeCustom, "CPI_US") != out[0] || c.BySID(out[1].ID) != out[1] || db.InsWrites != 2 || db.AliasWrites != 0 {
			t.Fatalf("catalog/master after Register: writes %d", db.InsWrites)
		}
		if id, tz, ok := c.CalendarOf(out[0].ID); !ok || id != "us_macro" || tz != "America/New_York" {
			t.Fatalf("calendar of a custom instrument = %q %q %v", id, tz, ok)
		}
		if stored := db.Versions(out[0].ID); len(stored) != 1 || stored[0].Ins.Scope != orm.ScopeCustom {
			t.Fatalf("stored custom instrument = %+v", stored)
		}

		// idempotent
		again, err := c.Register(ctx, cpi, basket)
		if err != nil || again[0] != out[0] || again[1] != out[1] || db.InsWrites != 2 {
			t.Fatalf("registering again: %v, writes %d", err, db.InsWrites)
		}
		// a runtime that starts later gets the same sids
		other := newMemCatalogOn(t, db, "binance")
		later, err := other.Register(ctx, cpi)
		if err != nil || later[0].ID != out[0].ID || db.InsWrites != 2 {
			t.Fatalf("registering in another runtime = %+v %v, writes %d", later, err, db.InsWrites)
		}

		// changed facts: one new version, same sid
		cpi.TZ = "UTC"
		changed, err := c.Register(ctx, cpi)
		if err != nil {
			t.Fatal(err)
		}
		if changed[0].ID != out[0].ID || changed[0].TZ != "UTC" || changed[0].Ver <= out[0].Ver || db.InsWrites != 3 || len(db.Versions(out[0].ID)) != 2 {
			t.Fatalf("re-registered with new facts = %+v, writes %d", changed[0], db.InsWrites)
		}
		if got := db.Versions(out[1].ID); len(got) != 1 {
			t.Fatalf("the unchanged instrument got %d versions", len(got))
		}

		if _, err := c.Register(ctx, &orm.Instrument{Scope: "research"}); err == nil {
			t.Fatal("an instrument without a symbol was registered")
		}
		if _, err := c.Register(ctx, nil); err == nil {
			t.Fatal("nil instrument was registered")
		}
		var none *Catalog
		if _, err := none.Register(ctx, cpi); err == nil {
			t.Fatal("nil catalog")
		}
		if out, err := c.Register(ctx); err != nil || len(out) != 0 {
			t.Fatalf("registering nothing = %+v %v", out, err)
		}
	})
}

func TestMergeVenueFactsKeepsWhatTheMasterOwns(t *testing.T) {
	cur := &orm.Instrument{ID: 3, Ver: 50, Scope: "binance", Symbol: "BTC/USDT", Tick: 0.01, ListMs: 100, DelistMs: 900,
		AggRules: "agg", RuleOverrides: "ovr", UnderlyingSid: 4, CalendarID: "binance", TZ: "UTC"}
	want := &orm.Instrument{Scope: "binance", Symbol: "BTC/USDT", Tick: 0.1, ListMs: 777}
	got := mergeVenueFacts(cur, want, nil)
	exp := &orm.Instrument{ID: 3, Ver: 50, Scope: "binance", Symbol: "BTC/USDT", Tick: 0.1, ListMs: 100, DelistMs: 900,
		AggRules: "agg", RuleOverrides: "ovr", UnderlyingSid: 4, CalendarID: "binance", TZ: "UTC"}
	if !reflect.DeepEqual(got, exp) {
		t.Fatalf("merged = %+v\n want   %+v", got, exp)
	}
	if want.ID != 0 || cur.Tick != 0.01 {
		t.Fatal("merge changed its inputs")
	}
	// the venue's values win where it reports them
	want = &orm.Instrument{Scope: "XNAS", Symbol: "BTC/USDT", ListMs: 777, DelistMs: 1200, UnderlyingSid: 9, CalendarID: "XNAS", TZ: "America/New_York"}
	cur.ListMs = 0
	got = mergeVenueFacts(cur, want, nil)
	if got.Scope != "XNAS" || got.ListMs != 777 || got.DelistMs != 1200 || got.UnderlyingSid != 9 || got.CalendarID != "XNAS" || got.TZ != "America/New_York" {
		t.Fatalf("venue facts = %+v", got)
	}
}

// A catalog that cached an instrument under its old scope follows a re-scope written by another catalog on its
// next load (the stored row is a newer version of the same sid); a sid that shows up under another identity
// without a newer version is still rejected.
func TestLoadVenueFollowsRescopeWrittenByAnotherCatalog(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		writer, db := newMemCatalog(t, quest, "alpaca")
		db.Seed(&orm.Instrument{ID: 7, Scope: "alpaca", Symbol: "AAPL", ListMs: 345600000})
		db.SeedAliases(orm.SymbolAlias{Sid: 7, Source: "alpaca", RawID: "AAPL"})
		reader := newMemCatalogOn(t, db, "alpaca")
		if err := memCatalogQueries(t, reader).LoadVenue(context.Background(), "alpaca"); err != nil {
			t.Fatal(err)
		}
		if got := reader.Get("alpaca", "AAPL"); got == nil || got.ID != 7 {
			t.Fatalf("precondition: reader holds the old identity, got %+v", got)
		}
		if report := syncVenue(t, writer, ormtest.NewFakeVenue("alpaca", ormtest.ListedStockMarket("AAPL", "XNAS", 0.01)), SyncOptions{NowMS: 1000}); report != (SyncReport{Updated: 1}) {
			t.Fatalf("re-scoping sync = %+v", report)
		}
		if err := memCatalogQueries(t, reader).LoadVenue(context.Background(), "alpaca"); err != nil {
			t.Fatalf("load after a re-scope by another catalog: %v", err)
		}
		got := reader.BySID(7)
		if got == nil || got.Scope != "XNAS" || reader.Get("XNAS", "AAPL") != got || reader.Get("alpaca", "AAPL") != nil {
			t.Fatalf("reader did not follow the re-scope: %+v", got)
		}
		if res, err := reader.Resolve("AAPL"); err != nil || res != got {
			t.Fatalf("venue lookup after the re-scope = %+v, %v", res, err)
		}
		// the same version under another identity is a sid collision, not a re-scope
		stale := got.Clone()
		stale.Scope = "XNYS"
		if err := reader.CacheChecked(stale); err == nil || !strings.Contains(err.Error(), "already cached for instrument") {
			t.Fatalf("expected a sid collision to be rejected, got %v", err)
		}
	})
}
