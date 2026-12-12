package orm

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banexg"
)

// legacyRow is an instrument as the carry-over from the former exsymbol catalog stores it: identity, contract
// form and listing state, no currencies and no rule facts.
func legacyRow(id int32, symbol, kind string, listMS, delistMS int64) *Instrument {
	return &Instrument{ID: id, Scope: "binance", Symbol: symbol, Asset: banexg.AssetCrypto, Kind: kind,
		ListMs: listMS, DelistMs: delistMS}
}

// seedLegacyMaster stores the carried-over rows and their venue aliases, the way the migration does.
func seedLegacyMaster(db *memInstrumentDB, rows ...*Instrument) {
	db.seed(rows...)
	for _, row := range rows {
		db.seedAliases(SymbolAlias{Sid: row.ID, Source: "binance", RawID: row.Symbol})
	}
}

type perpRun struct {
	catalog *Catalog
	market  *exg.MarketCtx
	venue   *marketVenue
	reports []*MarketSyncReport
}

// syncPerpRun is one run (its own catalog) of a USDT perp market on the shared master.
func syncPerpRun(t *testing.T, db *memInstrumentDB, state *core.State, table ...*banexg.Market) (*perpRun, error) {
	t.Helper()
	r := &perpRun{venue: newMarketVenue("binance", banexg.MarketLinear, table...)}
	r.venue.offline = state.NetDisable
	markets := &exg.Markets{}
	r.market = markets.AddMarket(&exg.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, r.venue, r.venue)
	r.catalog = newMemCatalogOn(t, db, "")
	r.catalog.BindMarkets(markets)
	reports, err := r.catalog.SyncMarkets(context.Background(), markets, MarketSyncOptions{Core: state, NowMS: 9000})
	r.reports = reports
	if err != nil {
		return r, err
	}
	return r, nil
}

func backtestCore() *core.State {
	return &core.State{RunMode: core.RunModeBackTest, BackTestMode: true}
}

func offlineCore() *core.State {
	return &core.State{RunMode: core.RunModeBackTest, BackTestMode: true, NetDisable: true}
}

func TestInstrumentFactless(t *testing.T) {
	row := legacyRow(7, "BTC/USDT:USDT", KindPerp, 100, 0)
	row.AggRules, row.RuleOverrides = `{"a":1}`, `{"lot":2}`
	if !row.factless() {
		t.Fatal("a carried-over row is factless")
	}
	withCcy := row.Clone()
	withCcy.Base, withCcy.Quote, withCcy.Settle = "BTC", "USDT", "USDT"
	if !withCcy.factless() {
		t.Fatal("currencies derived from the symbol are not venue facts")
	}
	venue := newFakeVenue("binance", cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
	if wantInstrument(t, venue, "BTC/USDT:USDT").factless() {
		t.Fatal("an instrument built from a venue market has facts")
	}
	for _, mutate := range []func(*Instrument){
		func(i *Instrument) { i.Tick = 0.1 }, func(i *Instrument) { i.CalendarID = "24x7" },
		func(i *Instrument) { i.Fees.RatesKnown = true }, func(i *Instrument) { i.Rules.QtyStep = 1 },
	} {
		cp := row.Clone()
		mutate(cp)
		if cp.factless() {
			t.Fatalf("%+v has a fact", cp)
		}
	}
}

func TestSymbolCurrencies(t *testing.T) {
	venue := newMarketVenue("binance", banexg.MarketLinear)
	for _, tc := range []struct {
		symbol, kind        string
		inverse             bool
		base, quote, settle string
	}{
		{"LUNA/USDT:USDT", KindPerp, false, "LUNA", "USDT", "USDT"},
		{"BTC/USD:BTC", KindPerp, true, "BTC", "USD", "BTC"},
		{"FTT/BUSD", KindSpot, false, "FTT", "BUSD", ""},
		// a contract whose symbol names no settle currency: linear settles in the quote, inverse in the base
		{"SRM/USDT", KindPerp, false, "SRM", "USDT", "USDT"},
		{"SRM/USD", KindFuture, true, "SRM", "USD", "SRM"},
	} {
		row := legacyRow(1, tc.symbol, tc.kind, 0, 500)
		row.Inverse = tc.inverse
		got := symbolCurrencies(venue, row)
		if got == nil || got.Base != tc.base || got.Quote != tc.quote || got.Settle != tc.settle {
			t.Fatalf("%s: %+v", tc.symbol, got)
		}
		if got.ID != 1 || got.DelistMs != 500 || got.Kind != tc.kind || !got.factless() {
			t.Fatalf("%s: identity or listing state changed: %+v", tc.symbol, got)
		}
	}
	// a code without a currency pair names nothing
	if got := symbolCurrencies(venue, legacyRow(1, "AAPL", KindSpot, 0, 0)); got != nil {
		t.Fatalf("AAPL = %+v", got)
	}
}

// A new database: a back-test or a data run stores the instruments of the market from the venue table it
// loaded, so the configured names resolve; the next run needs neither the network nor the table.
func TestSyncMarketsRegistersUnknownInstrumentsOnANewDatabase(t *testing.T) {
	eachBackend(t, func(t *testing.T, quest bool) {
		db := newMemInstrumentDB(quest)
		for name, state := range map[string]*core.State{"backtest": backtestCore(), "data": {RunMode: core.RunModeData}} {
			t.Run(name, func(t *testing.T) {
				db := db
				if name == "data" {
					db = newMemInstrumentDB(quest)
				}
				run, err := syncPerpRun(t, db, state, cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"),
					cryptoPerpMarket("ETH/USDT:USDT", "ETH", "USDT"), cryptoSpotMarket("BTC/USDT", "BTC", "USDT"))
				if err != nil {
					t.Fatal(err)
				}
				report := run.reports[0]
				if !report.Persisted || report.Added != 2 || report.Completed != 0 {
					t.Fatalf("report = %+v, want the two perps added", report)
				}
				items, resErr := run.catalog.ResolveNames([]string{"BTC/USDT:USDT", "ETH/USDT:USDT"}, nil)
				if resErr != nil || len(items) != 2 {
					t.Fatalf("ResolveNames = %v, %v", items, resErr)
				}
				btc := items[0]
				if btc.Quote != "USDT" || btc.Settle != "USDT" || btc.Tick != 0.1 || btc.factless() {
					t.Fatalf("stored BTC = %+v, want the venue's facts", btc)
				}
				// only the market's instruments are stored
				if len(db.live()) != 2 || len(db.liveAliases()) != 2 {
					t.Fatalf("master: %d instruments, %d aliases", len(db.live()), len(db.liveAliases()))
				}
			})
		}
		// offline, without a venue table: the stored instruments carry everything the run needs
		writes := db.InsWrites
		run, err := syncPerpRun(t, db, offlineCore())
		if err != nil {
			t.Fatal(err)
		}
		if run.reports[0].Persisted || db.InsWrites != writes {
			t.Fatalf("offline run wrote the master: %+v", run.reports[0])
		}
		items, resErr := run.catalog.ResolveNames([]string{"BTC/USDT:USDT"}, nil)
		if resErr != nil || len(items) != 1 || items[0].Tick != 0.1 || run.catalog.MarketOf(items[0]) != run.market {
			t.Fatalf("offline ResolveNames = %v, %v", items, resErr)
		}
		if _, rsErr := run.catalog.RuleSet(items[0].ID); rsErr != nil {
			t.Fatalf("rule set offline: %v", rsErr)
		}
	})
}

// A database migrated from the exsymbol catalog: its rows have no currencies and no rule facts, so no market
// accepts them. Any run completes them: from the venue table when the venue still lists the instrument, from
// the symbol when it was delisted. Sids, list and delist times and aggregation rules stay.
func TestSyncMarketsCompletesCarriedOverInstruments(t *testing.T) {
	eachBackend(t, func(t *testing.T, quest bool) {
		db := newMemInstrumentDB(quest)
		btc := legacyRow(3, "BTC/USDT:USDT", KindPerp, 1500000000000, 0)
		btc.AggRules = `{"volume":"sum"}`
		luna := legacyRow(8, "LUNA/USDT:USDT", KindPerp, 1600000000000, 1652400000000)
		spot := legacyRow(9, "ETH/BTC", KindSpot, 1400000000000, 0)
		seedLegacyMaster(db, btc, luna, spot)
		table := []*banexg.Market{cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"), cryptoSpotMarket("ETH/BTC", "ETH", "BTC")}

		// before the fix this is where a back-test stopped: the stored rows do not belong to the market
		probe := newMemCatalogOn(t, db, "")
		if err := probe.loadScopes("binance"); err != nil {
			t.Fatal(err)
		}
		if got := probe.BySID(3); got == nil || !got.factless() || got.Quote != "" {
			t.Fatalf("seeded row = %+v", got)
		}

		run, err := syncPerpRun(t, db, backtestCore(), table...)
		if err != nil {
			t.Fatal(err)
		}
		report := run.reports[0]
		if !report.Persisted || report.Added != 0 || report.Completed != 2 {
			t.Fatalf("report = %+v, want BTC and LUNA completed", report)
		}
		items, resErr := run.catalog.ResolveNames([]string{"BTC/USDT:USDT", "LUNA/USDT:USDT"}, nil)
		if resErr != nil || len(items) != 2 {
			t.Fatalf("ResolveNames = %v, %v", items, resErr)
		}
		gotBTC, gotLUNA := items[0], items[1]
		if gotBTC.ID != 3 || gotBTC.Base != "BTC" || gotBTC.Quote != "USDT" || gotBTC.Settle != "USDT" || gotBTC.Tick != 0.1 ||
			gotBTC.MaxLeverage != 125 || gotBTC.ListMs != 1500000000000 || gotBTC.DelistMs != 0 || gotBTC.AggRules != btc.AggRules {
			t.Fatalf("completed BTC = %+v", gotBTC)
		}
		if gotLUNA.ID != 8 || gotLUNA.Base != "LUNA" || gotLUNA.Quote != "USDT" || gotLUNA.Settle != "USDT" ||
			gotLUNA.ListMs != 1600000000000 || gotLUNA.DelistMs != 1652400000000 || gotLUNA.Tick != 0 {
			t.Fatalf("delisted LUNA = %+v, want its currencies and its delist time", gotLUNA)
		}
		if run.catalog.MarketOf(gotLUNA) != run.market {
			t.Fatal("the delisted instrument does not belong to its market")
		}
		if _, rsErr := run.catalog.RuleSet(gotLUNA.ID); rsErr != nil {
			t.Fatalf("rule set of the delisted instrument: %v", rsErr)
		}
		// the spot row is not an instrument of this market: untouched
		if got := run.catalog.BySID(9); got == nil || got.Quote != "" || len(db.Versions(9)) != 1 {
			t.Fatalf("spot row = %+v (%d versions)", got, len(db.Versions(9)))
		}
		if len(db.Versions(3)) != 2 || len(db.Versions(8)) != 2 || len(db.live()) != 3 {
			t.Fatalf("versions: BTC %d, LUNA %d, live %d", len(db.Versions(3)), len(db.Versions(8)), len(db.live()))
		}

		// a second run finds complete rows and writes nothing, online or offline
		writes, aliasWrites := db.InsWrites, db.AliasWrites
		for name, state := range map[string]*core.State{"online": backtestCore(), "offline": offlineCore()} {
			var again *perpRun
			if name == "offline" {
				again, err = syncPerpRun(t, db, state)
			} else {
				again, err = syncPerpRun(t, db, state, table...)
			}
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if again.reports[0].Persisted || db.InsWrites != writes || db.AliasWrites != aliasWrites {
				t.Fatalf("%s second run wrote the master: %+v", name, again.reports[0])
			}
			if got, resErr := again.catalog.ResolveNames([]string{"BTC/USDT:USDT", "LUNA/USDT:USDT"}, nil); resErr != nil || len(got) != 2 {
				t.Fatalf("%s second run ResolveNames = %v, %v", name, got, resErr)
			}
		}

		// a table that lists the delisted instrument again (a market snapshot) gives it the venue's facts
		relisted, err := syncPerpRun(t, db, backtestCore(), append(table, cryptoPerpMarket("LUNA/USDT:USDT", "LUNA", "USDT"))...)
		if err != nil {
			t.Fatal(err)
		}
		if got := relisted.catalog.BySID(8); got.Tick != 0.1 || got.DelistMs != 1652400000000 || relisted.reports[0].Completed != 1 {
			t.Fatalf("LUNA from the table = %+v, report %+v", got, relisted.reports[0])
		}
	})
}

// Offline on a migrated database, before any online run: the currencies come from the symbols, which is enough
// for the stored rows to belong to their market; the first online run then adds the venue's facts.
func TestSyncMarketsCompletesCarriedOverInstrumentsOffline(t *testing.T) {
	eachBackend(t, func(t *testing.T, quest bool) {
		db := newMemInstrumentDB(quest)
		seedLegacyMaster(db, legacyRow(3, "BTC/USDT:USDT", KindPerp, 1500000000000, 0))
		run, err := syncPerpRun(t, db, offlineCore())
		if err != nil {
			t.Fatal(err)
		}
		items, resErr := run.catalog.ResolveNames([]string{"BTC/USDT:USDT"}, nil)
		if resErr != nil || len(items) != 1 || items[0].ID != 3 || items[0].Settle != "USDT" || items[0].Tick != 0 {
			t.Fatalf("offline ResolveNames = %v, %v", items, resErr)
		}
		online, err := syncPerpRun(t, db, backtestCore(), cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
		if err != nil {
			t.Fatal(err)
		}
		if got := online.catalog.BySID(3); got.Tick != 0.1 || got.ListMs != 1500000000000 || len(db.Versions(3)) != 3 {
			t.Fatalf("BTC after the online run = %+v (%d versions)", got, len(db.Versions(3)))
		}
	})
}

// QuestDB polling path: the completed versions become visible after a few reads and the run goes on.
func TestCompleteInstrumentsQuestWaitsUntilVersionsAreVisible(t *testing.T) {
	db := newMemInstrumentDB(true)
	seedLegacyMaster(db, legacyRow(3, "BTC/USDT:USDT", KindPerp, 0, 0), legacyRow(8, "LUNA/USDT:USDT", KindPerp, 0, 77))
	fastQuestWaits(t, 5*time.Second)
	polls := 0
	oldWait := questWaitForCondition
	questWaitForCondition = func(ctx context.Context, timeout, interval time.Duration, check func() (bool, error)) (bool, error) {
		return oldWait(ctx, timeout, interval, func() (bool, error) {
			polls++
			return check()
		})
	}
	t.Cleanup(func() { questWaitForCondition = oldWait })
	db.Lag = 4
	run, err := syncPerpRun(t, db, backtestCore(), cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
	if err != nil {
		t.Fatalf("sync with a lagging WAL: %v", err)
	}
	if run.reports[0].Completed != 2 || polls < 5 {
		t.Fatalf("completed %d after %d polls, want 2 after at least 5", run.reports[0].Completed, polls)
	}
	for _, sid := range []int32{3, 8} {
		vers := db.Versions(sid)
		if len(vers) != 2 || vers[1].wait != 0 {
			t.Fatalf("sid %d: the written version was not awaited: %+v", sid, vers)
		}
	}
}

// QuestDB timeout path: versions that never become visible are a typed error. The written versions stay, no
// compensating or destructive statement runs, the catalog keeps serving what was written, and the run after the
// WAL caught up writes nothing.
func TestCompleteInstrumentsQuestVisibilityTimeoutKeepsWrittenVersions(t *testing.T) {
	db := newMemInstrumentDB(true)
	seedLegacyMaster(db, legacyRow(3, "BTC/USDT:USDT", KindPerp, 0, 0), legacyRow(8, "LUNA/USDT:USDT", KindPerp, 0, 77))
	fastQuestWaits(t, 30*time.Millisecond)
	db.Lag = -1
	run, err := syncPerpRun(t, db, backtestCore(), cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
	if err == nil || !strings.Contains(err.Error(), "questdb row version not visible before timeout: table=instrument_q") {
		t.Fatalf("sync with invisible versions = %v, want the visibility timeout", err)
	}
	if db.InsWrites != 2 || len(db.Versions(3)) != 2 || len(db.Versions(8)) != 2 {
		t.Fatalf("written versions after the timeout: writes=%d BTC=%d LUNA=%d", db.InsWrites, len(db.Versions(3)), len(db.Versions(8)))
	}
	for _, sql := range db.Statements {
		if !strings.HasPrefix(sql, "INSERT INTO instrument_q (") {
			t.Fatalf("timeout path ran a destructive or foreign statement: %s", sql)
		}
	}
	for _, sid := range []int32{3, 8} {
		if v := db.Versions(sid)[1]; v.deleted || v.wait == 0 || v.ins.Quote != "USDT" {
			t.Fatalf("sid %d: written version = %+v", sid, v)
		}
	}
	if got := run.catalog.BySID(3); got.Tick != 0.1 || run.catalog.BySID(8).DelistMs != 77 || run.catalog.BySID(8).Quote != "USDT" {
		t.Fatalf("catalog after the timeout rolled back to the stale read: %+v", got)
	}

	// the WAL catches up: the next run reads complete rows and writes nothing
	db.showPending()
	db.Lag = 0
	again, err := syncPerpRun(t, db, backtestCore(), cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
	if err != nil {
		t.Fatal(err)
	}
	if db.InsWrites != 2 || again.reports[0].Persisted {
		t.Fatalf("retry wrote %d more versions: %+v", db.InsWrites-2, again.reports[0])
	}
	if items, resErr := again.catalog.ResolveNames([]string{"BTC/USDT:USDT", "LUNA/USDT:USDT"}, nil); resErr != nil || len(items) != 2 {
		t.Fatalf("ResolveNames after the retry = %v, %v", items, resErr)
	}
}

// A live run completes what SyncVenue does not reach: carried-over rows the venue no longer lists.
func TestLiveSyncCompletesDelistedCarriedOverInstruments(t *testing.T) {
	eachBackend(t, func(t *testing.T, quest bool) {
		db := newMemInstrumentDB(quest)
		seedLegacyMaster(db, legacyRow(3, "BTC/USDT:USDT", KindPerp, 100, 0), legacyRow(8, "LUNA/USDT:USDT", KindPerp, 100, 77))
		run, err := syncPerpRun(t, db, &core.State{RunMode: core.RunModeLive, LiveMode: true}, cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
		if err != nil {
			t.Fatal(err)
		}
		report := run.reports[0]
		if !report.Persisted || report.Updated != 1 || report.Completed != 1 || report.Added != 0 {
			t.Fatalf("live report = %+v", report)
		}
		if got := run.catalog.BySID(3); got.Tick != 0.1 || got.ListMs != 100 {
			t.Fatalf("BTC = %+v", got)
		}
		if got := run.catalog.BySID(8); got.Quote != "USDT" || got.Settle != "USDT" || got.DelistMs != 77 {
			t.Fatalf("LUNA = %+v, want currencies and the stored delist time", got)
		}
	})
}

// The whole start-up of a back-test whose pool names a delisted instrument of a migrated database: the name
// resolves in the market, and the retired-member registration (back-tests that replay retired symbols) accepts
// it from its stored history without changing what the master holds.
func TestDelistedCarriedOverInstrumentResolvesForBacktest(t *testing.T) {
	eachBackend(t, func(t *testing.T, quest bool) {
		db := newMemInstrumentDB(quest)
		seedLegacyMaster(db, legacyRow(3, "BTC/USDT:USDT", KindPerp, 100, 0), legacyRow(8, "LUNA/USDT:USDT", KindPerp, 100, 5000))
		run, err := syncPerpRun(t, db, backtestCore(), cryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
		if err != nil {
			t.Fatal(err)
		}
		cfg := &config.Config{TimeRange: &config.TimeTuple{StartMS: 1000, EndMS: 9000}}
		cfg.Pairs = []string{"LUNA/USDT:USDT", "BTC"}
		if resErr := run.catalog.ResolveConfigSymbols(cfg); resErr != nil {
			t.Fatalf("ResolveConfigSymbols: %v", resErr)
		}
		if len(cfg.Pairs) != 2 || cfg.Pairs[0] != "LUNA/USDT:USDT" || cfg.Pairs[1] != "BTC/USDT:USDT" {
			t.Fatalf("resolved pairs = %v", cfg.Pairs)
		}
		old := klineRangeLookup
		defer func() { klineRangeLookup = old }()
		klineRangeLookup = func(_ *Catalog, sid int32, tf string) (int64, int64, error) {
			if sid == 8 && tf == "1h" {
				return 100, 5000, nil
			}
			return 0, 0, nil
		}
		writes := db.InsWrites
		skipped, ensErr := EnsureCurSymbolsSkippingUnavailable(run.catalog, run.venue, cfg.Pairs, cfg, "", backtestCore())
		if ensErr != nil || len(skipped) != 0 {
			t.Fatalf("retired registration = %v, %v", skipped, ensErr)
		}
		luna := run.catalog.BySID(8)
		if luna.Quote != "USDT" || luna.DelistMs != 5000 || run.catalog.MarketOf(luna) != run.market || db.InsWrites != writes {
			t.Fatalf("LUNA after registration = %+v (%d more versions)", luna, db.InsWrites-writes)
		}
	})
}
