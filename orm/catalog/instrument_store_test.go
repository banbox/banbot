package catalog

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
)

// memCatalogQueries is the catalog-bound query set of a catalog built by newMemCatalog.
func memCatalogQueries(t *testing.T, c *Catalog) *CatalogQueries {
	t.Helper()
	q, conn, err := c.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	conn.Release()
	return NewCatalogQueries(On(q).WithSeriesCatalog(c), c)
}

// testCatalogOnStorage is a catalog of the venue with its own SID allocator on storage (one storage identity).
func testCatalogOnStorage(t testing.TB, storage *ormStorage.Storage, venue string) *Catalog {
	t.Helper()
	allocator := NewSIDAllocatorForStorage(storage.IdentityKey, "")
	t.Cleanup(func() { _ = os.RemoveAll(allocator.SharedReservationRoot()) })
	return NewCatalogWithStorage(storage, allocator, venue)
}

func seedMemCatalog(t *testing.T, c *Catalog, db *ormtest.MemInstrumentDB, items ...*orm.Instrument) {
	t.Helper()
	db.Seed(items...)
	if err := memCatalogQueries(t, c).LoadAll(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func insVer(id int32, verMS int64, tick float64, deleted bool) instrumentVersion {
	return instrumentVersion{Instrument: &orm.Instrument{ID: id, Ver: verMS * 1000, Scope: "s", Symbol: fmt.Sprint("I", id), Tick: tick}, deleted: deleted}
}

func TestPickInstrumentVersionsAtTime(t *testing.T) {
	rows := func() []instrumentVersion {
		// deliberately unsorted
		return []instrumentVersion{
			insVer(2, 1500, 21, false),
			insVer(1, 2000, 12, false), insVer(1, 1000, 11, false), insVer(1, 3000, 12, true),
			insVer(3, 2500, 31, false), insVer(3, 500, 0, true),
			insVer(4, 4000, 41, true),
			{Instrument: &orm.Instrument{ID: 1, Ver: 2000*1000 + 400, Scope: "s", Symbol: "I1", Tick: 13}},
		}
	}
	for _, tc := range []struct {
		name string
		at   int64
		want map[int32]float64 // sid -> tick of the picked version
	}{
		// before the first version of an instrument: its earliest live version (the best knowledge of that time)
		{"before everything", 100, map[int32]float64{1: 11, 2: 21, 3: 31}},
		// sid 3 was a tombstone at 500..2500: deleted then
		{"first version of sid 1", 1000, map[int32]float64{1: 11, 2: 21}},
		{"between versions", 1999, map[int32]float64{1: 11, 2: 21}},
		// every version written within the millisecond is in effect at it
		{"at a version", 2000, map[int32]float64{1: 13, 2: 21}},
		{"sid 3 is live again", 2500, map[int32]float64{1: 13, 2: 21, 3: 31}},
		{"sid 1 deleted", 3000, map[int32]float64{2: 21, 3: 31}},
		{"far future", 1 << 40, map[int32]float64{2: 21, 3: 31}},
	} {
		got := pickInstrumentVersions(rows(), tc.at)
		have := make(map[int32]float64, len(got))
		for i, item := range got {
			have[item.ID] = item.Tick
			if i > 0 && got[i-1].ID >= item.ID {
				t.Errorf("%s: result is not ordered by sid: %d before %d", tc.name, got[i-1].ID, item.ID)
			}
		}
		if !reflect.DeepEqual(have, tc.want) {
			t.Errorf("%s (at %d): picked %v, want %v", tc.name, tc.at, have, tc.want)
		}
	}
	if got := pickInstrumentVersions(nil, 5); got != nil {
		t.Fatalf("no rows = %v", got)
	}
}

// A fact that did not change writes nothing; a changed fact writes exactly one new version, on both backends.
func TestUpdateInstrumentWritesOneVersionPerChange(t *testing.T) {
	for _, quest := range []bool{false, true} {
		t.Run(ormtest.BackendName(quest), func(t *testing.T) {
			c, db := newMemCatalog(t, quest, "binance")
			seedMemCatalog(t, c, db,
				&orm.Instrument{ID: 1, Ver: 1_600_000_000_000_000, Scope: "binance", Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", Tick: 0.01, ListMs: 100},
				&orm.Instrument{ID: 2, Ver: 1_600_000_000_000_001, Scope: "binance", Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT", Tick: 0.01})
			cq := memCatalogQueries(t, c)
			ctx := context.Background()
			old := c.BySID(1)

			// same listing times: nothing to write
			if err := cq.SetListMS(ctx, SetListMSParams{ID: 1, ListMs: 100}); err != nil {
				t.Fatal(err)
			}
			if written, err := cq.SaveInstrument(ctx, old.Clone()); err != nil || written {
				t.Fatalf("SaveInstrument of unchanged facts = (%v, %v)", written, err)
			}
			if err := cq.SetAggRules(ctx, SetAggRulesParams{ID: 1}); err != nil {
				t.Fatal(err)
			}
			if db.InsWrites != 0 || len(db.Versions(1)) != 1 || c.BySID(1) != old {
				t.Fatalf("unchanged facts wrote %d versions (statements %q)", db.InsWrites, db.Statements)
			}

			// one changed fact: one version
			if err := cq.SetListMS(ctx, SetListMSParams{ID: 1, ListMs: 100, DelistMs: 900}); err != nil {
				t.Fatal(err)
			}
			vers := db.Versions(1)
			if db.InsWrites != 1 || len(vers) != 2 || vers[1].Deleted {
				t.Fatalf("one changed fact wrote %d versions, stored %d", db.InsWrites, len(vers))
			}
			cur := c.BySID(1)
			if cur == old || cur.DelistMs != 900 || cur.ListMs != 100 || cur.Ver <= old.Ver || old.DelistMs != 0 {
				t.Fatalf("published version = %+v (old %+v)", cur, old)
			}
			if !orm.SameInstrument(vers[1].Ins, cur) || vers[1].Ins.Ver != cur.Ver {
				t.Fatalf("stored version %+v differs from the published %+v", vers[1].Ins, cur)
			}
			if !quest && (len(db.Statements) != 1 || db.Statements[0] != pgUpdateInstrumentSQL) {
				t.Fatalf("postgres statements = %q, want the single version+current statement", db.Statements)
			}
			if got := db.Versions(2); len(got) != 1 {
				t.Fatalf("another instrument got %d versions", len(got))
			}

			time.Sleep(2 * time.Millisecond) // versions are told apart by millisecond when read as of a time
			// SaveInstrument replaces every fact but keeps identity and version time under the store's control
			want := cur.Clone()
			want.Tick, want.Ver = 0.5, 1
			want.Fees = orm.InsFees{Items: []rule.SpecFee{{Type: rule.FeeCommission, Basis: "notional", Rate: 0.001}}}
			if written, err := cq.SaveInstrument(ctx, want); err != nil || !written {
				t.Fatalf("SaveInstrument = (%v, %v)", written, err)
			}
			saved := c.BySID(1)
			if db.InsWrites != 2 || saved.Tick != 0.5 || saved.Ver <= cur.Ver || !saved.SameFacts(want) {
				t.Fatalf("saved version = %+v, writes %d", saved, db.InsWrites)
			}
			if written, err := cq.SaveInstrument(ctx, want); err != nil || written || db.InsWrites != 2 {
				t.Fatalf("saving the same facts again = (%v, %v), writes %d", written, err, db.InsWrites)
			}
			// the stored history is readable as versions and as of a time
			q := cq.Queries
			history, err := On(q).ListInstrumentVersions(ctx, 1)
			if err != nil || len(history) != 3 || history[0].DelistMs != 0 || history[1].DelistMs != 900 || history[2].Tick != 0.5 {
				t.Fatalf("history = %+v %v", history, err)
			}
			at, err := On(q).GetInstrumentAt(ctx, 1, history[1].Ver/1000)
			if err != nil || at == nil || at.DelistMs != 900 || at.Tick != 0.01 {
				t.Fatalf("version at the second write = %+v %v", at, err)
			}
			if at, err = On(q).GetInstrumentAt(ctx, 1, 5); err != nil || at == nil || at.Ver != old.Ver {
				t.Fatalf("version before the first = %+v %v, want the earliest", at, err)
			}
			all, err := On(q).ListInstrumentsAt(ctx, "binance", history[0].Ver/1000+1)
			if err != nil || len(all) != 2 || all[0].ID != 1 || all[0].DelistMs != 0 || all[1].ID != 2 {
				t.Fatalf("scope as of the first version = %+v %v", all, err)
			}
			if none, err := On(q).ListInstrumentsAt(ctx, "okx", 1<<40); err != nil || len(none) != 0 {
				t.Fatalf("another scope = %+v %v", none, err)
			}

			// an identity owned by another sid cannot be taken, and nothing is written
			clash := saved.Clone()
			clash.Symbol = "ETH/USDT"
			if _, err := cq.SaveInstrument(ctx, clash); err == nil || !strings.Contains(err.Error(), "already belongs to sid 2") {
				t.Fatalf("identity clash = %v", err)
			}
			if db.InsWrites != 2 || c.Get("binance", "ETH/USDT").ID != 2 {
				t.Fatal("a rejected update was written")
			}
		})
	}
}

func TestUpdateInstrumentUnknownSIDAndUncachedInstrument(t *testing.T) {
	for _, quest := range []bool{false, true} {
		t.Run(ormtest.BackendName(quest), func(t *testing.T) {
			c, db := newMemCatalog(t, quest, "binance")
			fastQuestWaits(c, 20*time.Millisecond)
			db.Seed(&orm.Instrument{ID: 4, Scope: "binance", Symbol: "SOL/USDT", Tick: 0.01})
			cq := memCatalogQueries(t, c)
			if err := cq.SetListMS(context.Background(), SetListMSParams{ID: 99, ListMs: 1}); err == nil || !strings.Contains(err.Error(), "sid 99") {
				t.Fatalf("unknown sid = %v", err)
			}
			if _, err := cq.SaveInstrument(context.Background(), &orm.Instrument{Scope: "binance", Symbol: "X"}); err == nil {
				t.Fatal("an instrument without a sid cannot be saved")
			}
			if db.InsWrites != 0 {
				t.Fatalf("failed updates wrote %d versions", db.InsWrites)
			}
			// the stored row is published even when no fact changes and the catalog did not hold it yet
			if err := cq.SetAggRules(context.Background(), SetAggRulesParams{ID: 4}); err != nil {
				t.Fatal(err)
			}
			if got := c.BySID(4); got == nil || got.Symbol != "SOL/USDT" || db.InsWrites != 0 {
				t.Fatalf("uncached instrument after a no-op update = %+v, writes %d", got, db.InsWrites)
			}
			if err := cq.SetAggRules(context.Background(), SetAggRulesParams{ID: 4, AggRules: `{"price":"last"}`}); err != nil {
				t.Fatal(err)
			}
			if got := c.BySID(4); got.AggRules != `{"price":"last"}` || db.InsWrites != 1 {
				t.Fatalf("agg rules = %+v, writes %d", got, db.InsWrites)
			}
		})
	}
}

// QuestDB regression (write-then-read is asynchronous): a version that never becomes visible is a timeout
// error; the row stays written, nothing is rolled back or written again, and the retry after the WAL caught up
// is a no-op.
func TestUpdateInstrumentQuestVisibilityTimeoutKeepsWrittenVersion(t *testing.T) {
	c, db := newMemCatalog(t, true, "binance")
	seedMemCatalog(t, c, db, &orm.Instrument{ID: 1, Scope: "binance", Symbol: "BTC/USDT", Tick: 0.01, ListMs: 100})
	fastQuestWaits(c, 30*time.Millisecond)
	cq := memCatalogQueries(t, c)
	old := c.BySID(1)
	db.Lag = -1 // rows written from now on never become visible

	err := cq.SetListMS(context.Background(), SetListMSParams{ID: 1, ListMs: 100, DelistMs: 900})
	if err == nil || !strings.Contains(err.Error(), "questdb row version not visible before timeout: table=instrument_q sid=1") {
		t.Fatalf("SetListMS with an invisible version = %v, want the visibility timeout", err)
	}
	vers := db.Versions(1)
	if db.InsWrites != 1 || len(vers) != 2 || vers[1].Deleted || vers[1].Ins.DelistMs != 900 || vers[1].Wait == 0 {
		t.Fatalf("written version after the timeout = %+v (writes %d): it must stay, without a compensating row", vers, db.InsWrites)
	}
	for _, sql := range db.Statements {
		if !strings.HasPrefix(sql, "INSERT INTO instrument_q (") {
			t.Fatalf("timeout path ran a destructive or foreign statement: %s", sql)
		}
	}
	// the catalog already serves the written version: it is not rolled back to the stale read
	cur := c.BySID(1)
	if cur.DelistMs != 900 || cur.Ver != vers[1].Ins.Ver || cur.Ver <= old.Ver {
		t.Fatalf("catalog after the timeout = %+v", cur)
	}

	// SaveInstrument reports the same condition: the version was written and its visibility is unknown
	db.Lag = -1
	next := cur.Clone()
	next.Tick = 0.5
	written, err := cq.SaveInstrument(context.Background(), next)
	if err == nil || !strings.Contains(err.Error(), "not visible before timeout") {
		t.Fatalf("SaveInstrument = (%v, %v)", written, err)
	}
	if !strings.Contains(err.Error(), "table=instrument_q") {
		t.Fatalf("timeout does not name the table: %v", err)
	}

	// once the WAL caught up the retry finds the version and writes nothing
	db.ShowPending()
	writes := db.InsWrites
	if err := cq.SetListMS(context.Background(), SetListMSParams{ID: 1, ListMs: 100, DelistMs: 900}); err != nil {
		t.Fatalf("retry after the row became visible: %v", err)
	}
	if db.InsWrites != writes {
		t.Fatalf("retry wrote %d more versions", db.InsWrites-writes)
	}
}

// The polling path: the written version becomes visible after a few reads and the call succeeds.
func TestUpdateInstrumentQuestWaitsUntilVersionIsVisible(t *testing.T) {
	c, db := newMemCatalog(t, true, "binance")
	seedMemCatalog(t, c, db, &orm.Instrument{ID: 1, Scope: "binance", Symbol: "BTC/USDT", Tick: 0.01})
	fastQuestWaits(c, 5*time.Second)
	polls := 0
	countQuestPolls(c, &polls)
	cq := memCatalogQueries(t, c)
	db.Lag = 4

	if err := cq.SetListMS(context.Background(), SetListMSParams{ID: 1, DelistMs: 900}); err != nil {
		t.Fatalf("SetListMS with a lagging WAL: %v", err)
	}
	vers := db.Versions(1)
	if len(vers) != 2 || vers[1].Wait != 0 || db.InsWrites != 1 {
		t.Fatalf("version was not awaited: %+v writes=%d", vers, db.InsWrites)
	}
	if polls < 5 {
		t.Fatalf("the wait polled %d times, want at least 5 (one read of the current row, four until the version shows)", polls)
	}
	// the next update reads the row that was just written, also through the wait
	db.Lag = 3
	if err := cq.SetListMS(context.Background(), SetListMSParams{ID: 1, DelistMs: 0}); err != nil {
		t.Fatal(err)
	}
	if got := c.BySID(1); got.DelistMs != 0 || len(db.Versions(1)) != 3 {
		t.Fatalf("second update = %+v", got)
	}
}

// The current row of an instrument that was just added may not be visible yet: the update waits for it, and
// when it never shows nothing is written.
func TestUpdateInstrumentQuestWaitsForTheCurrentRow(t *testing.T) {
	c, db := newMemCatalog(t, true, "binance")
	fastQuestWaits(c, 30*time.Millisecond)
	cq := memCatalogQueries(t, c)
	db.Seed(&orm.Instrument{ID: 1, Scope: "binance", Symbol: "BTC/USDT", Tick: 0.01})
	db.Vers[0].Wait = -1

	err := cq.SetListMS(context.Background(), SetListMSParams{ID: 1, DelistMs: 900})
	if err == nil || !strings.Contains(err.Error(), "questdb row not visible before timeout: table=instrument_q sid=1") {
		t.Fatalf("update of an invisible instrument = %v", err)
	}
	if db.InsWrites != 0 || len(db.Statements) != 0 || c.BySID(1) != nil {
		t.Fatalf("an update based on an empty read wrote %d versions: %q", db.InsWrites, db.Statements)
	}
	db.Vers[0].Wait = 3
	if err := cq.SetListMS(context.Background(), SetListMSParams{ID: 1, DelistMs: 900}); err != nil {
		t.Fatalf("update once the row shows: %v", err)
	}
	if db.InsWrites != 1 || c.BySID(1).DelistMs != 900 {
		t.Fatalf("writes=%d catalog=%+v", db.InsWrites, c.BySID(1))
	}
}

func TestSaveAliasesSkipsUnchangedAndUpsertsChanged(t *testing.T) {
	for _, quest := range []bool{false, true} {
		t.Run(ormtest.BackendName(quest), func(t *testing.T) {
			c, db := newMemCatalog(t, quest, "tushare")
			seedMemCatalog(t, c, db,
				&orm.Instrument{ID: 1, Scope: "XSHE", Symbol: "000022.SZ", Asset: banexg.AssetStock, Quote: "CNY"},
				&orm.Instrument{ID: 2, Scope: "XSHE", Symbol: "001872.SZ", Asset: banexg.AssetStock, Quote: "CNY"})
			cq := memCatalogQueries(t, c)
			ctx := context.Background()
			a := &orm.SymbolAlias{Sid: 1, Source: "tushare", RawID: "000022"}
			b := &orm.SymbolAlias{Sid: 2, Source: "tushare", RawID: "001872", StartMs: 2000}
			w := &orm.SymbolAlias{Sid: 1, Source: "wind", RawID: "000022.SZ"}
			if err := cq.SaveAliases(ctx, []*orm.SymbolAlias{a, b, w}); err != nil {
				t.Fatal(err)
			}
			if db.AliasWrites != 3 || len(db.LiveAliases()) != 3 || c.ByAlias("tushare", "000022").ID != 1 || c.ByAlias("wind", "000022.SZ").ID != 1 {
				t.Fatalf("first save: writes=%d stored=%+v", db.AliasWrites, db.LiveAliases())
			}
			// unchanged aliases are not written again
			if err := cq.SaveAliases(ctx, []*orm.SymbolAlias{a, b, w}); err != nil || db.AliasWrites != 3 {
				t.Fatalf("unchanged save: writes=%d err=%v", db.AliasWrites, err)
			}
			if err := cq.SaveAliases(ctx, nil); err != nil || db.AliasWrites != 3 {
				t.Fatalf("empty save: writes=%d err=%v", db.AliasWrites, err)
			}
			// the code was renamed: the old alias ends, and only it is written
			ended := &orm.SymbolAlias{Sid: 1, Source: "tushare", RawID: "000022", EndMs: 2000}
			if err := cq.SaveAliases(ctx, []*orm.SymbolAlias{ended, b, w}); err != nil {
				t.Fatal(err)
			}
			if db.AliasWrites != 4 {
				t.Fatalf("one changed alias wrote %d rows", db.AliasWrites-3)
			}
			stored, err := On(cq.Queries).ListAliases(ctx, "tushare")
			if err != nil || !reflect.DeepEqual(stored, []*orm.SymbolAlias{ended, b}) {
				t.Fatalf("stored tushare aliases = %+v %v", stored, err)
			}
			if got := c.ByAliasAt("tushare", "000022", 2000); got != nil {
				t.Fatalf("ended alias still resolves at its end: %+v", got)
			}
			// the code is reused for another instrument from a later date: a second row of the same raw id
			reused := &orm.SymbolAlias{Sid: 2, Source: "tushare", RawID: "000022", StartMs: 5000}
			if err := cq.SaveAliases(ctx, []*orm.SymbolAlias{reused}); err != nil {
				t.Fatal(err)
			}
			if db.AliasWrites != 5 || c.ByAlias("tushare", "000022").ID != 2 || c.ByAliasAt("tushare", "000022", 1000).ID != 1 {
				t.Fatalf("reused code: writes=%d", db.AliasWrites)
			}
			// re-pointing a row (same key, another sid) is an upsert, not a second row
			if err := cq.SaveAliases(ctx, []*orm.SymbolAlias{{Sid: 2, Source: "wind", RawID: "000022.SZ"}}); err != nil {
				t.Fatal(err)
			}
			if all, _ := On(cq.Queries).ListAliases(ctx, ""); len(all) != 4 || db.AliasWrites != 6 || c.ByAlias("wind", "000022.SZ").ID != 2 {
				t.Fatalf("re-pointed alias: stored=%d writes=%d", len(all), db.AliasWrites)
			}

			// another runtime sees exactly the stored aliases
			other := newMemCatalogOn(t, db, "tushare")
			if err := memCatalogQueries(t, other).LoadVenue(context.Background(), "tushare"); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(other.Aliases(0), []*orm.SymbolAlias{ended, reused, b}) || other.ByAlias("tushare", "001872").ID != 2 {
				t.Fatalf("aliases loaded by another runtime = %+v", other.Aliases(0))
			}
			if other.ByAlias("wind", "000022.SZ") != nil {
				t.Fatal("loading one venue loaded the aliases of another")
			}

			// deleting: only aliases the catalog holds exactly are written
			if err := cq.DelAliases(ctx, []*orm.SymbolAlias{{Sid: 9, Source: "tushare", RawID: "nope"}, a}); err != nil || db.AliasWrites != 6 {
				t.Fatalf("deleting unknown aliases: writes=%d err=%v", db.AliasWrites, err)
			}
			if err := cq.DelAliases(ctx, []*orm.SymbolAlias{reused}); err != nil {
				t.Fatal(err)
			}
			stored, err = On(cq.Queries).ListAliases(ctx, "tushare")
			if err != nil || db.AliasWrites != 7 || !reflect.DeepEqual(stored, []*orm.SymbolAlias{ended, b}) {
				t.Fatalf("after delete: stored=%+v writes=%d err=%v", stored, db.AliasWrites, err)
			}
			if c.ByAliasAt("tushare", "000022", 6000) != nil || c.ByAlias("tushare", "000022").ID != 1 {
				t.Fatal("deleted alias still resolves")
			}

			for _, bad := range []*orm.SymbolAlias{
				nil, {Source: "tushare", RawID: "x"}, {Sid: 1, RawID: "x"}, {Sid: 1, Source: "tushare"},
				{Sid: 1, Source: "tushare", RawID: "x", StartMs: 10, EndMs: 10}, {Sid: 1, Source: "tushare", RawID: "x", StartMs: 10, EndMs: 5},
			} {
				if err := cq.SaveAliases(ctx, []*orm.SymbolAlias{{Sid: 1, Source: "ok", RawID: "ok"}, bad}); err == nil {
					t.Fatalf("invalid alias %+v was accepted", bad)
				}
			}
			if db.AliasWrites != 7 || c.ByAlias("ok", "ok") != nil {
				t.Fatal("a batch with an invalid alias was partly written")
			}
		})
	}
}

// QuestDB regression: alias versions that never become visible are a timeout error; the rows stay written and
// cached, and the retry does not write them again.
func TestSaveAliasesQuestVisibilityTimeoutKeepsWrittenRows(t *testing.T) {
	c, db := newMemCatalog(t, true, "tushare")
	seedMemCatalog(t, c, db, &orm.Instrument{ID: 1, Scope: "XSHE", Symbol: "000022.SZ", Asset: banexg.AssetStock, Quote: "CNY"})
	fastQuestWaits(c, 30*time.Millisecond)
	cq := memCatalogQueries(t, c)
	db.Lag = -1
	aliases := []*orm.SymbolAlias{{Sid: 1, Source: "tushare", RawID: "000022"}, {Sid: 1, Source: "wind", RawID: "000022.SZ"}}

	err := cq.SaveAliases(context.Background(), aliases)
	if err == nil || !strings.Contains(err.Error(), "questdb row version not visible before timeout: table=symbol_alias_q rows=2") {
		t.Fatalf("SaveAliases with invisible rows = %v, want the visibility timeout", err)
	}
	if db.AliasWrites != 2 || len(db.AliasVers) != 2 || db.AliasVers[0].Deleted || db.AliasVers[1].Deleted {
		t.Fatalf("alias rows after the timeout = %d writes, %d rows: they must stay, without tombstones", db.AliasWrites, len(db.AliasVers))
	}
	if !db.AliasVers[1].Ts.After(db.AliasVers[0].Ts) {
		t.Fatalf("alias versions of one batch share a timestamp: %v %v", db.AliasVers[0].Ts, db.AliasVers[1].Ts)
	}
	for _, sql := range db.Statements {
		if !strings.HasPrefix(sql, "INSERT INTO symbol_alias_q (") {
			t.Fatalf("timeout path ran another statement: %s", sql)
		}
	}
	if c.ByAlias("tushare", "000022") == nil || c.ByAlias("wind", "000022.SZ") == nil {
		t.Fatal("written aliases were rolled back from the catalog")
	}
	// retry: nothing new to write, with or without the WAL having caught up
	if err := cq.SaveAliases(context.Background(), aliases); err != nil || db.AliasWrites != 2 {
		t.Fatalf("retry = %v, writes %d", err, db.AliasWrites)
	}
	db.ShowPending()
	if stored, err := On(cq.Queries).ListAliases(context.Background(), ""); err != nil || len(stored) != 2 {
		t.Fatalf("stored aliases once visible = %+v %v", stored, err)
	}
	// deleting has the same contract: the tombstone stays written
	db.Lag = -1
	err = cq.DelAliases(context.Background(), aliases[:1])
	if err == nil || !strings.Contains(err.Error(), "table=symbol_alias_q rows=1") {
		t.Fatalf("DelAliases with an invisible tombstone = %v", err)
	}
	if db.AliasWrites != 3 || !db.AliasVers[2].Deleted || c.ByAlias("tushare", "000022") != nil {
		t.Fatalf("tombstone after the timeout: writes=%d", db.AliasWrites)
	}
}

func TestSaveAliasesQuestWaitsUntilRowsAreVisible(t *testing.T) {
	c, db := newMemCatalog(t, true, "tushare")
	seedMemCatalog(t, c, db, &orm.Instrument{ID: 1, Scope: "XSHE", Symbol: "000022.SZ", Asset: banexg.AssetStock, Quote: "CNY"})
	fastQuestWaits(c, 5*time.Second)
	polls := 0
	countQuestPolls(c, &polls)
	cq := memCatalogQueries(t, c)
	db.Lag = 3
	if err := cq.SaveAliases(context.Background(), []*orm.SymbolAlias{{Sid: 1, Source: "tushare", RawID: "000022"}, {Sid: 1, Source: "wind", RawID: "000022.SZ"}}); err != nil {
		t.Fatalf("SaveAliases with a lagging WAL: %v", err)
	}
	// one check of the metadata seed WAL (it shares the visibility poll now) and three until the rows show
	if polls != 4 || db.AliasVers[0].Wait != 0 || db.AliasVers[1].Wait != 0 {
		t.Fatalf("the wait polled %d times, rows %+v %+v", polls, db.AliasVers[0], db.AliasVers[1])
	}
}

func TestDelInstrumentWritesTombstone(t *testing.T) {
	for _, quest := range []bool{false, true} {
		t.Run(ormtest.BackendName(quest), func(t *testing.T) {
			c, db := newMemCatalog(t, quest, "binance")
			seedMemCatalog(t, c, db,
				&orm.Instrument{ID: 1, Scope: "binance", Symbol: "BTC/USDT", Tick: 0.01},
				&orm.Instrument{ID: 2, Scope: "binance", Symbol: "ETH/USDT", Tick: 0.01})
			cq := memCatalogQueries(t, c)
			ctx := context.Background()
			first := c.BySID(1).Ver
			if err := cq.DelInstrument(ctx, 1); err != nil {
				t.Fatal(err)
			}
			vers := db.Versions(1)
			if len(vers) != 2 || !vers[1].Deleted || vers[1].Ins.Ver <= first || db.InsWrites != 1 {
				t.Fatalf("versions after delete = %+v", vers)
			}
			if c.BySID(1) != nil || c.Get("binance", "BTC/USDT") != nil || c.BySID(2) == nil {
				t.Fatal("deleted instrument is still in the catalog")
			}
			live, err := On(cq.Queries).ListInstruments(ctx, "")
			if err != nil || len(live) != 1 || live[0].ID != 2 {
				t.Fatalf("live instruments = %+v %v", live, err)
			}
			if scopes, err := On(cq.Queries).ListScopes(ctx); err != nil || !reflect.DeepEqual(scopes, []string{"binance"}) {
				t.Fatalf("scopes = %v %v", scopes, err)
			}
			// history keeps the instrument; as of now it is gone
			if history, err := On(cq.Queries).ListInstrumentVersions(ctx, 1); err != nil || len(history) != 1 {
				t.Fatalf("history of a deleted instrument = %+v %v", history, err)
			}
			if at, err := On(cq.Queries).GetInstrumentAt(ctx, 1, first/1000); err != nil || at == nil {
				t.Fatalf("deleted instrument as of its first version = %+v %v", at, err)
			}
			if at, err := On(cq.Queries).GetInstrumentAt(ctx, 1, time.Now().Add(time.Hour).UnixMilli()); err != nil || at != nil {
				t.Fatalf("deleted instrument as of later = %+v %v", at, err)
			}
			if byID, err := On(cq.Queries).ListInstrumentsByIDs(ctx, []int32{1, 2}); err != nil || len(byID) != 1 || byID[0].ID != 2 {
				t.Fatalf("ListInstrumentsByIDs = %+v %v", byID, err)
			}
		})
	}
}

// QuestDB regression: adding instruments whose rows do not become visible before the timeout keeps the
// recovery marker, so the next run can verify (and replay) the insert instead of losing or duplicating the sid.
// (TestAddSymbolsQuestVisibilityTimeoutKeepsPendingIdentity covers the same path with a scripted database.)
func TestAddInstrumentsQuestVisibilityTimeoutKeepsRecoveryMarker(t *testing.T) {
	c, db := newMemCatalog(t, true, "binance")
	fastQuestWaits(c, 30*time.Millisecond)
	db.Lag = -1
	arg := []*orm.Instrument{{Scope: "binance", Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", Tick: 0.01}}
	markerGlob := filepath.Join(c.recoveryRoot, "exsymbol-*.pending.json")

	n, err := memCatalogQueries(t, c).AddInstruments(context.Background(), arg)
	if err == nil || !strings.Contains(err.Error(), "instrument rows not visible before timeout") {
		t.Fatalf("AddInstruments with invisible rows = (%d, %v), want the visibility timeout", n, err)
	}
	markers, _ := filepath.Glob(markerGlob)
	if len(markers) != 1 {
		t.Fatalf("recovery markers after the timeout = %v, want exactly one", markers)
	}
	vers := db.Versions(1)
	if db.InsWrites != 1 || len(vers) != 1 || vers[0].Deleted {
		t.Fatalf("rows after the timeout = %+v (writes %d): the insert must stay", vers, db.InsWrites)
	}
	if data, readErr := os.ReadFile(markers[0]); readErr != nil || !strings.Contains(string(data), "BTC/USDT") {
		t.Fatalf("marker does not carry the pending instrument: %s %v", data, readErr)
	}

	// the WAL catches up: the retry confirms the same sid, removes the marker and does not insert a second sid
	db.ShowPending()
	db.Lag = 0
	n, err = memCatalogQueries(t, c).AddInstruments(context.Background(), arg)
	if err != nil || n != 1 {
		t.Fatalf("retry = (%d, %v)", n, err)
	}
	if got := c.Get("binance", "BTC/USDT"); got == nil || got.ID != 1 || got.Tick != 0.01 {
		t.Fatalf("instrument after the retry = %+v", got)
	}
	if markers, _ = filepath.Glob(markerGlob); len(markers) != 0 {
		t.Fatalf("confirmed insert left markers: %v", markers)
	}
	if len(db.Live()) != 1 || len(db.Versions(2)) != 0 {
		t.Fatalf("retry allocated another sid: %+v", db.Live())
	}
}

// TestInstrumentStorePostgresIntegration runs the instrument master against a real PostgreSQL:
//
//	BANBOT_TEST_INTEGRATION=1 BANBOT_TEST_PG_URL='postgres:///postgres?host=/tmp' go test -run TestInstrumentStorePostgresIntegration ./orm/
//
// Everything happens in one transaction inside a schema created for the test and is rolled back; no existing
// table is read or written.
func TestInstrumentStorePostgresIntegration(t *testing.T) {
	testutil.RequireIntegration(t)
	url := os.Getenv("BANBOT_TEST_PG_URL")
	if url == "" {
		t.Skip("set BANBOT_TEST_PG_URL to run the PostgreSQL instrument store test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(context.Background()); err != nil {
			t.Errorf("rollback: %v", err)
		}
	}()
	schema := fmt.Sprintf("banbot_p31_test_%d", time.Now().UnixNano())
	exec := func(sql string) {
		t.Helper()
		if _, err := tx.Exec(ctx, sql); err != nil {
			t.Fatalf("%v\n%s", err, sql)
		}
	}
	exec(`CREATE SCHEMA ` + schema)
	exec(`SET LOCAL search_path TO ` + schema)
	// the catalog the migration carries over: empty here
	exec(`CREATE TABLE exsymbol (id int4 NOT NULL PRIMARY KEY, exchange varchar(50) NOT NULL, exg_real varchar(50) NOT NULL DEFAULT '',
market varchar(20) NOT NULL, symbol varchar(50) NOT NULL, combined boolean NOT NULL DEFAULT false, list_ms int8 NOT NULL DEFAULT 0,
delist_ms int8 NOT NULL DEFAULT 0, agg_rules text NOT NULL DEFAULT '')`)
	sections := strings.Split(ormStorage.DdlPgMigrations, "-- version")
	// the section that creates the instrument master (later sections only drop retired tables)
	var last []string
	for _, section := range sections {
		if part := strings.SplitN(section, "\n", 2); len(part) == 2 && strings.Contains(part[1], "CREATE TABLE IF NOT EXISTS public.instrument") {
			last = part
		}
	}
	if len(last) != 2 {
		t.Fatal("no migration section creates the instrument master")
	}
	for _, stmt := range strings.Split(strings.ReplaceAll(last[1], "public.", ""), ";") {
		if strings.TrimSpace(stmt) != "" {
			exec(stmt)
		}
	}

	storage := storagetest.TestStorage(t, false)
	storage.TestDB = tx
	pgq := storage.NewQueries(tx)
	c := testCatalogOnStorage(t, storage, "alpaca")
	cq := On(pgq).WithCatalog(c)
	fixtures := ormtest.InstrumentFixtures()
	var adds []*orm.Instrument
	for _, fx := range fixtures {
		ins, err := orm.NewInstrument(fx.Venue, fx.Info, fx.Market)
		if err != nil {
			t.Fatal(err)
		}
		adds = append(adds, ins)
	}
	if n, err := cq.AddInstruments(ctx, adds); err != nil || n != int64(len(adds)) {
		t.Fatalf("AddInstruments = (%d, %v)", n, err)
	}
	sids := make(map[string]int32)
	for i, want := range adds {
		got := c.Get(want.Scope, want.Symbol)
		if got == nil || got.ID <= 0 || got.Ver <= 0 {
			t.Fatalf("%s was not stored: %+v", fixtures[i].Name, got)
		}
		for key, sid := range sids {
			if sid == got.ID {
				t.Fatalf("%s and %s share sid %d", key, got.Key(), sid)
			}
		}
		sids[got.Key()] = got.ID
		if !got.SameFacts(want) {
			t.Fatalf("%s: facts changed in PostgreSQL\n got  %+v\n want %+v", fixtures[i].Name, got, want)
		}
		spec, err := got.Spec()
		if err != nil {
			t.Fatal(err)
		}
		wantSpec, _ := want.Spec()
		if !reflect.DeepEqual(spec, wantSpec) {
			t.Fatalf("%s: rule spec changed in PostgreSQL\n got  %+v\n want %+v", fixtures[i].Name, spec, wantSpec)
		}
	}
	// the same identity again (another venue reporting the same listed instrument) returns the stored sid
	aapl := c.Get("XNAS", "AAPL.US")
	again := &orm.Instrument{Scope: "XNAS", Symbol: "AAPL.US", Asset: banexg.AssetStock, Quote: "USD", Tick: 5}
	other := testCatalogOnStorage(t, storage, "ibkr")
	if n, err := On(pgq).WithCatalog(other).AddInstruments(ctx, []*orm.Instrument{again}); err != nil || n != 1 {
		t.Fatalf("adding a stored identity = (%d, %v)", n, err)
	}
	if got := other.Get("XNAS", "AAPL.US"); got == nil || got.ID != aapl.ID || got.Tick != aapl.Tick || !got.SameFacts(aapl) {
		t.Fatalf("same identity = %+v, want the stored sid %d with the stored facts", got, aapl.ID)
	}
	var rows, verRows int
	if err := tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM instrument), (SELECT count(*) FROM instrument_ver)`).Scan(&rows, &verRows); err != nil {
		t.Fatal(err)
	}
	if rows != len(adds) || verRows != len(adds) {
		t.Fatalf("stored rows = %d current, %d versions, want %d each", rows, verRows, len(adds))
	}

	// a changed fact writes a second version; an unchanged one writes nothing
	firstVer := aapl.Ver
	time.Sleep(5 * time.Millisecond)
	if err := cq.SetListMS(ctx, SetListMSParams{ID: aapl.ID, ListMs: 345600000, DelistMs: 0}); err != nil {
		t.Fatal(err)
	}
	if err := cq.SetListMS(ctx, SetListMSParams{ID: aapl.ID, ListMs: 345600000, DelistMs: 0}); err != nil {
		t.Fatal(err)
	}
	history, err := On(cq.Queries).ListInstrumentVersions(ctx, aapl.ID)
	if err != nil || len(history) != 2 || history[0].Ver != firstVer || history[0].ListMs != 0 || history[1].ListMs != 345600000 || history[1].Ver <= firstVer {
		t.Fatalf("versions = %+v %v", history, err)
	}
	if !history[0].SameFacts(aapl) || c.BySID(aapl.ID).Ver != history[1].Ver {
		t.Fatalf("first version changed or catalog not published: %+v", history[0])
	}
	if at, err := On(cq.Queries).GetInstrumentAt(ctx, aapl.ID, firstVer/1000); err != nil || at == nil || at.ListMs != 0 {
		t.Fatalf("version at the insert = %+v %v", at, err)
	}
	if at, err := On(cq.Queries).GetInstrumentAt(ctx, aapl.ID, history[1].Ver/1000); err != nil || at == nil || at.ListMs != 345600000 {
		t.Fatalf("version at the update = %+v %v", at, err)
	}
	if at, err := On(cq.Queries).GetInstrumentAt(ctx, aapl.ID, 1000); err != nil || at == nil || at.Ver != firstVer {
		t.Fatalf("version before the first = %+v %v", at, err)
	}
	asOf, err := On(cq.Queries).ListInstrumentsAt(ctx, "XSHG", firstVer/1000)
	if err != nil || len(asOf) != 4 {
		t.Fatalf("XSHG as of the insert = %d instruments %v, want the a-share, the etf, the bond and the index", len(asOf), err)
	}
	scopes, err := On(cq.Queries).ListScopes(ctx)
	slices.Sort(scopes) // the database orders by its collation
	if err != nil || !reflect.DeepEqual(scopes, []string{"XNAS", "XSGE", "XSHG", "binance", "oanda"}) {
		t.Fatalf("scopes = %v %v", scopes, err)
	}

	// aliases
	rb := c.Get("XSGE", "rb2601")
	aliases := []*orm.SymbolAlias{
		{Sid: aapl.ID, Source: "alpaca", RawID: "AAPL"},
		{Sid: aapl.ID, Source: "ibkr", RawID: "AAPL.NASDAQ", StartMs: 1000, EndMs: 9000},
		{Sid: rb.ID, Source: "ibkr", RawID: "RB.F2601"},
	}
	if err := cq.SaveAliases(ctx, aliases); err != nil {
		t.Fatal(err)
	}
	if err := cq.SaveAliases(ctx, aliases); err != nil {
		t.Fatal(err)
	}
	stored, err := On(cq.Queries).ListAliases(ctx, "")
	if err != nil || !reflect.DeepEqual(stored, aliases) {
		t.Fatalf("stored aliases = %+v %v", stored, err)
	}
	moved := &orm.SymbolAlias{Sid: aapl.ID, Source: "ibkr", RawID: "AAPL.NASDAQ", StartMs: 1000}
	if err := cq.SaveAliases(ctx, []*orm.SymbolAlias{moved}); err != nil {
		t.Fatal(err)
	}
	if stored, err = On(cq.Queries).ListAliases(ctx, "ibkr"); err != nil || !reflect.DeepEqual(stored, []*orm.SymbolAlias{moved, aliases[2]}) {
		t.Fatalf("ibkr aliases after the upsert = %+v %v", stored, err)
	}
	// LoadVenue: a venue sees the instruments it has an alias for, whatever their scope
	ibkr := testCatalogOnStorage(t, storage, "ibkr")
	if err := On(pgq).WithCatalog(ibkr).LoadVenue(context.Background(), "ibkr"); err != nil {
		t.Fatal(err)
	}
	if ibkr.SymbolCount() != 2 {
		t.Fatalf("ibkr loaded %d instruments, want the two it has aliases for", ibkr.SymbolCount())
	}
	if got, err := ibkr.Resolve("AAPL.NASDAQ"); err != nil || got.ID != aapl.ID || got.Scope != "XNAS" || got.ListMs != 345600000 {
		t.Fatalf("ibkr alias resolves to %+v %v", got, err)
	}
	if got := ibkr.ResolveVenue("ibkr", "RB.F2601"); got == nil || got.ID != rb.ID || !got.SameFacts(rb) {
		t.Fatalf("future loaded through its alias = %+v", got)
	}
	// a future has no asset-wide default profile: the market names it (config markets.<label>.profile)
	resolver, err := EmbeddedRuleResolver()
	if err != nil {
		t.Fatal(err)
	}
	ibkr.SetRuleProfiles(resolver, func(ins *orm.Instrument) string {
		if ins.Asset == banexg.AssetFuture {
			return "cn_future"
		}
		return DefaultRuleProfile(ins)
	})
	if rs, err := ibkr.RuleSet(rb.ID); err != nil || rs.Profile() != "cn_future" || rs.Multiplier() != 10 {
		t.Fatalf("rules of the stored future: %v", err)
	}
	if err := cq.DelAliases(ctx, aliases[2:]); err != nil {
		t.Fatal(err)
	}
	if stored, err = On(cq.Queries).ListAliases(ctx, "ibkr"); err != nil || len(stored) != 1 || c.ByAlias("ibkr", "RB.F2601") != nil {
		t.Fatalf("aliases after delete = %+v %v", stored, err)
	}

	// delete: gone from the current table, kept as history with a tombstone
	if err := cq.DelInstrument(ctx, rb.ID); err != nil {
		t.Fatal(err)
	}
	if c.BySID(rb.ID) != nil {
		t.Fatal("deleted instrument is still cached")
	}
	if live, err := On(cq.Queries).ListInstruments(ctx, "XSGE"); err != nil || len(live) != 0 {
		t.Fatalf("live XSGE instruments after delete = %+v %v", live, err)
	}
	var tombstones int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM instrument_ver WHERE sid = $1 AND is_deleted`, rb.ID).Scan(&tombstones); err != nil || tombstones != 1 {
		t.Fatalf("tombstones = %d %v", tombstones, err)
	}
	if at, err := On(cq.Queries).GetInstrumentAt(ctx, rb.ID, time.Now().Add(time.Hour).UnixMilli()); err != nil || at != nil {
		t.Fatalf("deleted instrument as of later = %+v %v", at, err)
	}
	if at, err := On(cq.Queries).GetInstrumentAt(ctx, rb.ID, firstVer/1000); err != nil || at == nil || !at.SameFacts(rb) {
		t.Fatalf("deleted instrument as of the insert = %+v %v", at, err)
	}
	// a new instrument after the delete gets a fresh sid from the sequence
	if n, err := cq.AddInstruments(ctx, []*orm.Instrument{{Scope: "XSGE", Symbol: "rb2605", Asset: banexg.AssetFuture, Kind: orm.KindFuture, Quote: "CNY"}}); err != nil || n != 1 {
		t.Fatalf("add after delete = (%d, %v)", n, err)
	}
	if got := c.Get("XSGE", "rb2605"); got == nil || got.ID == rb.ID || sids[got.Key()] != 0 {
		t.Fatalf("instrument added after a delete = %+v", got)
	}
}
