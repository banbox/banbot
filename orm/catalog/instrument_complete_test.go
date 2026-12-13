package catalog

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
)

func TestSymbolCurrencies(t *testing.T) {
	venue := ormtest.NewMarketVenue("binance", banexg.MarketLinear)
	for _, tc := range []struct {
		symbol, kind        string
		inverse             bool
		base, quote, settle string
	}{
		{"LUNA/USDT:USDT", orm.KindPerp, false, "LUNA", "USDT", "USDT"},
		{"BTC/USD:BTC", orm.KindPerp, true, "BTC", "USD", "BTC"},
		{"FTT/BUSD", orm.KindSpot, false, "FTT", "BUSD", ""},
		// a contract whose symbol names no settle currency: linear settles in the quote, inverse in the base
		{"SRM/USDT", orm.KindPerp, false, "SRM", "USDT", "USDT"},
		{"SRM/USD", orm.KindFuture, true, "SRM", "USD", "SRM"},
	} {
		row := ormtest.LegacyRow(1, tc.symbol, tc.kind, 0, 500)
		row.Inverse = tc.inverse
		got := symbolCurrencies(venue, row)
		if got == nil || got.Base != tc.base || got.Quote != tc.quote || got.Settle != tc.settle {
			t.Fatalf("%s: %+v", tc.symbol, got)
		}
		if got.ID != 1 || got.DelistMs != 500 || got.Kind != tc.kind || !got.Factless() {
			t.Fatalf("%s: identity or listing state changed: %+v", tc.symbol, got)
		}
	}
	// a code without a currency pair names nothing
	if got := symbolCurrencies(venue, ormtest.LegacyRow(1, "AAPL", orm.KindSpot, 0, 0)); got != nil {
		t.Fatalf("AAPL = %+v", got)
	}
}

// A new database: a back-test or a data run stores the instruments of the market from the venue table it
// loaded, so the configured names resolve; the next run needs neither the network nor the table.
func TestSyncMarketsRegistersUnknownInstrumentsOnANewDatabase(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		db := ormtest.NewMemInstrumentDB(quest)
		for name, state := range map[string]*core.State{"backtest": ormtest.BacktestCore(), "data": core.NewStateWith(core.WithMode(core.ModeData))} {
			t.Run(name, func(t *testing.T) {
				db := db
				if name == "data" {
					db = ormtest.NewMemInstrumentDB(quest)
				}
				run, err := SyncPerpRun(t, db, state, ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"),
					ormtest.CryptoPerpMarket("ETH/USDT:USDT", "ETH", "USDT"), ormtest.CryptoSpotMarket("BTC/USDT", "BTC", "USDT"))
				if err != nil {
					t.Fatal(err)
				}
				report := run.reports[0]
				if !report.Persisted || report.Added != 2 || report.Completed != 0 {
					t.Fatalf("report = %+v, want the two perps added", report)
				}
				items, resErr := run.Catalog.ResolveNames([]string{"BTC/USDT:USDT", "ETH/USDT:USDT"}, nil)
				if resErr != nil || len(items) != 2 {
					t.Fatalf("ResolveNames = %v, %v", items, resErr)
				}
				btc := items[0]
				if btc.Quote != "USDT" || btc.Settle != "USDT" || btc.Tick != 0.1 || btc.Factless() {
					t.Fatalf("stored BTC = %+v, want the venue's facts", btc)
				}
				// only the market's instruments are stored
				if len(db.Live()) != 2 || len(db.LiveAliases()) != 2 {
					t.Fatalf("master: %d instruments, %d aliases", len(db.Live()), len(db.LiveAliases()))
				}
			})
		}
		// offline, without a venue table: the stored instruments carry everything the run needs
		writes := db.InsWrites
		run, err := SyncPerpRun(t, db, ormtest.OfflineCore())
		if err != nil {
			t.Fatal(err)
		}
		if run.reports[0].Persisted || db.InsWrites != writes {
			t.Fatalf("offline run wrote the master: %+v", run.reports[0])
		}
		items, resErr := run.Catalog.ResolveNames([]string{"BTC/USDT:USDT"}, nil)
		if resErr != nil || len(items) != 1 || items[0].Tick != 0.1 || run.Catalog.MarketOf(items[0]) != run.Market {
			t.Fatalf("offline ResolveNames = %v, %v", items, resErr)
		}
		if _, rsErr := run.Catalog.RuleSet(items[0].ID); rsErr != nil {
			t.Fatalf("rule set offline: %v", rsErr)
		}
	})
}

// A database migrated from the exsymbol catalog: its rows have no currencies and no rule facts, so no market
// accepts them. Any run completes them: from the venue table when the venue still lists the instrument, from
// the symbol when it was delisted. Sids, list and delist times and aggregation rules stay.
func TestSyncMarketsCompletesCarriedOverInstruments(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		db := ormtest.NewMemInstrumentDB(quest)
		btc := ormtest.LegacyRow(3, "BTC/USDT:USDT", orm.KindPerp, 1500000000000, 0)
		btc.AggRules = `{"volume":"sum"}`
		luna := ormtest.LegacyRow(8, "LUNA/USDT:USDT", orm.KindPerp, 1600000000000, 1652400000000)
		spot := ormtest.LegacyRow(9, "ETH/BTC", orm.KindSpot, 1400000000000, 0)
		ormtest.SeedLegacyMaster(db, btc, luna, spot)
		table := []*banexg.Market{ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"), ormtest.CryptoSpotMarket("ETH/BTC", "ETH", "BTC")}

		// before the fix this is where a back-test stopped: the stored rows do not belong to the market
		probe := newMemCatalogOn(t, db, "")
		if err := probe.loadScopes(context.Background(), "binance"); err != nil {
			t.Fatal(err)
		}
		if got := probe.BySID(3); got == nil || !got.Factless() || got.Quote != "" {
			t.Fatalf("seeded row = %+v", got)
		}

		run, err := SyncPerpRun(t, db, ormtest.BacktestCore(), table...)
		if err != nil {
			t.Fatal(err)
		}
		report := run.reports[0]
		if !report.Persisted || report.Added != 0 || report.Completed != 2 {
			t.Fatalf("report = %+v, want BTC and LUNA completed", report)
		}
		items, resErr := run.Catalog.ResolveNames([]string{"BTC/USDT:USDT", "LUNA/USDT:USDT"}, nil)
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
		if run.Catalog.MarketOf(gotLUNA) != run.Market {
			t.Fatal("the delisted instrument does not belong to its market")
		}
		if _, rsErr := run.Catalog.RuleSet(gotLUNA.ID); rsErr != nil {
			t.Fatalf("rule set of the delisted instrument: %v", rsErr)
		}
		// the spot row is not an instrument of this market: untouched
		if got := run.Catalog.BySID(9); got == nil || got.Quote != "" || len(db.Versions(9)) != 1 {
			t.Fatalf("spot row = %+v (%d versions)", got, len(db.Versions(9)))
		}
		if len(db.Versions(3)) != 2 || len(db.Versions(8)) != 2 || len(db.Live()) != 3 {
			t.Fatalf("versions: BTC %d, LUNA %d, live %d", len(db.Versions(3)), len(db.Versions(8)), len(db.Live()))
		}

		// a second run finds complete rows and writes nothing, online or offline
		writes, aliasWrites := db.InsWrites, db.AliasWrites
		for name, state := range map[string]*core.State{"online": ormtest.BacktestCore(), "offline": ormtest.OfflineCore()} {
			var again *perpRun
			if name == "offline" {
				again, err = SyncPerpRun(t, db, state)
			} else {
				again, err = SyncPerpRun(t, db, state, table...)
			}
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if again.reports[0].Persisted || db.InsWrites != writes || db.AliasWrites != aliasWrites {
				t.Fatalf("%s second run wrote the master: %+v", name, again.reports[0])
			}
			if got, resErr := again.Catalog.ResolveNames([]string{"BTC/USDT:USDT", "LUNA/USDT:USDT"}, nil); resErr != nil || len(got) != 2 {
				t.Fatalf("%s second run ResolveNames = %v, %v", name, got, resErr)
			}
		}

		// a table that lists the delisted instrument again (a market snapshot) gives it the venue's facts
		relisted, err := SyncPerpRun(t, db, ormtest.BacktestCore(), append(table, ormtest.CryptoPerpMarket("LUNA/USDT:USDT", "LUNA", "USDT"))...)
		if err != nil {
			t.Fatal(err)
		}
		if got := relisted.Catalog.BySID(8); got.Tick != 0.1 || got.DelistMs != 1652400000000 || relisted.reports[0].Completed != 1 {
			t.Fatalf("LUNA from the table = %+v, report %+v", got, relisted.reports[0])
		}
	})
}

// Offline on a migrated database, before any online run: the currencies come from the symbols, which is enough
// for the stored rows to belong to their market; the first online run then adds the venue's facts.
func TestSyncMarketsCompletesCarriedOverInstrumentsOffline(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		db := ormtest.NewMemInstrumentDB(quest)
		ormtest.SeedLegacyMaster(db, ormtest.LegacyRow(3, "BTC/USDT:USDT", orm.KindPerp, 1500000000000, 0))
		run, err := SyncPerpRun(t, db, ormtest.OfflineCore())
		if err != nil {
			t.Fatal(err)
		}
		items, resErr := run.Catalog.ResolveNames([]string{"BTC/USDT:USDT"}, nil)
		if resErr != nil || len(items) != 1 || items[0].ID != 3 || items[0].Settle != "USDT" || items[0].Tick != 0 {
			t.Fatalf("offline ResolveNames = %v, %v", items, resErr)
		}
		online, err := SyncPerpRun(t, db, ormtest.BacktestCore(), ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
		if err != nil {
			t.Fatal(err)
		}
		if got := online.Catalog.BySID(3); got.Tick != 0.1 || got.ListMs != 1500000000000 || len(db.Versions(3)) != 3 {
			t.Fatalf("BTC after the online run = %+v (%d versions)", got, len(db.Versions(3)))
		}
	})
}

// QuestDB polling path: the completed versions become visible after a few reads and the run goes on.
func TestCompleteInstrumentsQuestWaitsUntilVersionsAreVisible(t *testing.T) {
	db := ormtest.NewMemInstrumentDB(true)
	ormtest.SeedLegacyMaster(db, ormtest.LegacyRow(3, "BTC/USDT:USDT", orm.KindPerp, 0, 0), ormtest.LegacyRow(8, "LUNA/USDT:USDT", orm.KindPerp, 0, 77))
	fastQuestWaitsOn(db, 5*time.Second)
	polls := 0
	countQuestPollsOn(db, &polls)
	db.Lag = 4
	run, err := SyncPerpRun(t, db, ormtest.BacktestCore(), ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
	if err != nil {
		t.Fatalf("sync with a lagging WAL: %v", err)
	}
	if run.reports[0].Completed != 2 || polls < 5 {
		t.Fatalf("completed %d after %d polls, want 2 after at least 5", run.reports[0].Completed, polls)
	}
	for _, sid := range []int32{3, 8} {
		vers := db.Versions(sid)
		if len(vers) != 2 || vers[1].Wait != 0 {
			t.Fatalf("sid %d: the written version was not awaited: %+v", sid, vers)
		}
	}
}

// QuestDB timeout path: versions that never become visible are a typed error. The written versions stay, no
// compensating or destructive statement runs, the catalog keeps serving what was written, and the run after the
// WAL caught up writes nothing.
func TestCompleteInstrumentsQuestVisibilityTimeoutKeepsWrittenVersions(t *testing.T) {
	db := ormtest.NewMemInstrumentDB(true)
	ormtest.SeedLegacyMaster(db, ormtest.LegacyRow(3, "BTC/USDT:USDT", orm.KindPerp, 0, 0), ormtest.LegacyRow(8, "LUNA/USDT:USDT", orm.KindPerp, 0, 77))
	fastQuestWaitsOn(db, 30*time.Millisecond)
	db.Lag = -1
	run, err := SyncPerpRun(t, db, ormtest.BacktestCore(), ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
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
		if v := db.Versions(sid)[1]; v.Deleted || v.Wait == 0 || v.Ins.Quote != "USDT" {
			t.Fatalf("sid %d: written version = %+v", sid, v)
		}
	}
	if got := run.Catalog.BySID(3); got.Tick != 0.1 || run.Catalog.BySID(8).DelistMs != 77 || run.Catalog.BySID(8).Quote != "USDT" {
		t.Fatalf("catalog after the timeout rolled back to the stale read: %+v", got)
	}

	// the WAL catches up: the next run reads complete rows and writes nothing
	db.ShowPending()
	db.Lag = 0
	again, err := SyncPerpRun(t, db, ormtest.BacktestCore(), ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
	if err != nil {
		t.Fatal(err)
	}
	if db.InsWrites != 2 || again.reports[0].Persisted {
		t.Fatalf("retry wrote %d more versions: %+v", db.InsWrites-2, again.reports[0])
	}
	if items, resErr := again.Catalog.ResolveNames([]string{"BTC/USDT:USDT", "LUNA/USDT:USDT"}, nil); resErr != nil || len(items) != 2 {
		t.Fatalf("ResolveNames after the retry = %v, %v", items, resErr)
	}
}

// A live run completes what SyncVenue does not reach: carried-over rows the venue no longer lists.
func TestLiveSyncCompletesDelistedCarriedOverInstruments(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		db := ormtest.NewMemInstrumentDB(quest)
		ormtest.SeedLegacyMaster(db, ormtest.LegacyRow(3, "BTC/USDT:USDT", orm.KindPerp, 100, 0), ormtest.LegacyRow(8, "LUNA/USDT:USDT", orm.KindPerp, 100, 77))
		run, err := SyncPerpRun(t, db, core.NewStateWith(core.WithMode(core.ModeLive), core.WithMode(core.ModeLive)), ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
		if err != nil {
			t.Fatal(err)
		}
		report := run.reports[0]
		if !report.Persisted || report.Updated != 1 || report.Completed != 1 || report.Added != 0 {
			t.Fatalf("live report = %+v", report)
		}
		if got := run.Catalog.BySID(3); got.Tick != 0.1 || got.ListMs != 100 {
			t.Fatalf("BTC = %+v", got)
		}
		if got := run.Catalog.BySID(8); got.Quote != "USDT" || got.Settle != "USDT" || got.DelistMs != 77 {
			t.Fatalf("LUNA = %+v, want currencies and the stored delist time", got)
		}
	})
}
