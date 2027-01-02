package catalog

import (
	"context"
	"strings"
	"testing"
	"time"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
)

// histCatalog stores three versions (2023-01-01: min notional 10, 2024-01-01: 100, 2025-06-01: 100 with a larger
// minimum quantity) and loads them into a catalog of the given backend.
func histCatalog(t *testing.T, quest bool) (*Catalog, *ormtest.MemInstrumentDB) {
	t.Helper()
	c, db := newMemCatalog(t, quest, "binance")
	seedMemCatalog(t, c, db,
		ormtest.HistPerp(ormtest.UtcMS(2023, 1, 1), 10, 0.001),
		ormtest.HistPerp(ormtest.UtcMS(2024, 1, 1), 100, 0.001),
		ormtest.HistPerp(ormtest.UtcMS(2025, 6, 1), 100, 0.01))
	return c, db
}

func notionalVerdict(t *testing.T, c *Catalog, atMS int64, price, qty float64) rule.Reason {
	t.Helper()
	rs, err := c.RuleSetAt(1, atMS)
	if err != nil {
		t.Fatal(err)
	}
	return rs.CheckNotional(price, qty)
}

func TestRuleSetAtFollowsStoredVersions(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, _ := histCatalog(t, quest)
		if c.HasRuleHistory() {
			t.Fatal("history is only on after LoadRuleHistory")
		}
		current, _ := c.RuleSet(1)
		if rs, _ := c.RuleSetAt(1, ormtest.UtcMS(2022, 1, 1)); rs != current {
			t.Fatal("without history RuleSetAt is RuleSet")
		}
		report, loadErr := c.LoadRuleHistory(context.Background(), RuleHistoryPolicy{BeforeFirst: RulesBeforeFirstEarliest})
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		if report.Instruments != 1 || report.Versions != 3 || report.Dated != 1 || report.FirstVerMS != ormtest.UtcMS(2023, 1, 1) {
			t.Fatalf("report = %+v", report)
		}
		// 5000 * 0.001 = 5 and 9000 * 0.001 = 9 are below the 10 of 2023; 20000 * 0.001 = 20 is below the 100 of 2024
		cases := []struct {
			name         string
			at           int64
			price, qty   float64
			wantNotional rule.Reason
		}{
			{"before the first version applies the earliest one", ormtest.UtcMS(2020, 1, 1), 5000, 0.001, rule.BelowMinNotional},
			{"before the first version, enough for the earliest", ormtest.UtcMS(2020, 1, 1), 20000, 0.001, rule.OK},
			{"inside the first version", ormtest.UtcMS(2023, 6, 1), 20000, 0.001, rule.OK},
			{"the very ms of a version belongs to it", ormtest.UtcMS(2024, 1, 1), 20000, 0.001, rule.BelowMinNotional},
			{"the ms before it belongs to the previous one", ormtest.UtcMS(2024, 1, 1) - 1, 20000, 0.001, rule.OK},
			{"latest version", ormtest.UtcMS(2026, 1, 1), 20000, 0.001, rule.BelowMinNotional},
			{"latest version, big order", ormtest.UtcMS(2026, 1, 1), 200000, 0.001, rule.OK},
		}
		for _, tc := range cases {
			if got := notionalVerdict(t, c, tc.at, tc.price, tc.qty); got != tc.wantNotional {
				t.Errorf("%s: CheckNotional = %v, want %v", tc.name, got, tc.wantNotional)
			}
		}
		// the minimum quantity changes in 2025-06
		rsOld, _ := c.RuleSetAt(1, ormtest.UtcMS(2025, 1, 1))
		rsNew, _ := c.RuleSetAt(1, ormtest.UtcMS(2025, 7, 1))
		if _, why := rsOld.RoundQty(true, 0.005, 0); why != rule.OK {
			t.Errorf("0.005 before the larger minimum = %v", why)
		}
		if _, why := rsNew.RoundQty(true, 0.005, 0); why != rule.BelowMinQty {
			t.Errorf("0.005 after the larger minimum = %v, want below_min_qty", why)
		}
		// an unknown instrument and a time of 0 fall back to the current rules
		if rs, _ := c.RuleSetAt(1, 0); rs != current {
			t.Error("time 0 must read the current rules")
		}
		sets, err := c.RuleSetsOf(1)
		if err != nil || len(sets) != 4 {
			t.Fatalf("RuleSetsOf = %d sets, err %v; want the before-first entry and three versions", len(sets), err)
		}
	})
}

func TestRuleHistoryBeforeFirstPolicies(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		before := ormtest.UtcMS(2021, 1, 1)
		c, _ := histCatalog(t, quest)
		// relaxed, no floor: the minimums go, the rounding stays
		if _, err := c.LoadRuleHistory(context.Background(), RuleHistoryPolicy{BeforeFirst: RulesBeforeFirstRelaxed}); err != nil {
			t.Fatal(err)
		}
		if got := notionalVerdict(t, c, before, 5000, 0.001); got != rule.OK {
			t.Errorf("relaxed: a 5 USDT order = %v, want ok", got)
		}
		rs, _ := c.RuleSetAt(1, before)
		if q, why := rs.RoundQty(true, 0.0004, 0); why != rule.BelowLot || q != 0 {
			t.Errorf("relaxed keeps the lot: 0.0004 -> (%v, %v)", q, why)
		}
		if q, why := rs.RoundQty(true, 0.0057, 0); why != rule.OK || q != 0.005 {
			t.Errorf("relaxed keeps the step rounding: 0.0057 -> (%v, %v)", q, why)
		}
		if tick := rs.TickAt(20000); tick != 0.1 {
			t.Errorf("relaxed keeps the tick: %v", tick)
		}
		// after the first version nothing is relaxed
		if got := notionalVerdict(t, c, ormtest.UtcMS(2023, 6, 1), 5000, 0.001); got != rule.BelowMinNotional {
			t.Errorf("relaxed policy must not touch the known versions: %v", got)
		}
		// relaxed with floors: the floor applies, but never above the version's own minimum
		if _, err := c.LoadRuleHistory(context.Background(), RuleHistoryPolicy{FloorNotional: 8, FloorQty: 0.002}); err != nil {
			t.Fatal(err)
		}
		if got := notionalVerdict(t, c, before, 5000, 0.001); got != rule.BelowMinNotional {
			t.Errorf("floor 8: a 5 USDT order = %v, want below_min_notional", got)
		}
		if got := notionalVerdict(t, c, before, 9000, 0.001); got != rule.OK {
			t.Errorf("floor 8: a 9 USDT order = %v, want ok", got)
		}
		rs, _ = c.RuleSetAt(1, before)
		if _, why := rs.RoundQty(true, 0.001, 0); why != rule.OK {
			t.Errorf("floor qty 0.002 never raises the version's minimum of 0.001, an order of 0.001 must pass: %v", why)
		}
		if _, why := rs.RoundQty(true, 0.0005, 0); why != rule.BelowLot {
			t.Errorf("0.0005 = %v", why)
		}
		// earliest: the first version as it is
		if _, err := c.LoadRuleHistory(context.Background(), RuleHistoryPolicy{BeforeFirst: RulesBeforeFirstEarliest}); err != nil {
			t.Fatal(err)
		}
		if got := notionalVerdict(t, c, before, 5000, 0.001); got != rule.BelowMinNotional {
			t.Errorf("earliest: a 5 USDT order = %v, want below_min_notional", got)
		}
		if err := (RuleHistoryPolicy{BeforeFirst: "latest"}).Validate(); err == nil {
			t.Error("an unknown policy must be rejected")
		}
		if err := (RuleHistoryPolicy{FloorQty: -1}).Validate(); err == nil {
			t.Error("a negative floor must be rejected")
		}
	})
}

// The first lookup into a version compiles it; every later one is a binary search and a pointer load.
func TestRuleSetAtHotPathDoesNotAllocateOrTouchStorage(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, db := histCatalog(t, quest)
		if _, err := c.LoadRuleHistory(context.Background(), RuleHistoryPolicy{}); err != nil {
			t.Fatal(err)
		}
		times := []int64{ormtest.UtcMS(2020, 1, 1), ormtest.UtcMS(2023, 5, 1), ormtest.UtcMS(2024, 5, 1), ormtest.UtcMS(2026, 1, 1)}
		for _, at := range times { // warm: compile every version once
			if _, err := c.RuleSetAt(1, at); err != nil {
				t.Fatal(err)
			}
		}
		db.Mu.Lock()
		stmts := len(db.Statements)
		db.Mu.Unlock()
		allocs := testing.AllocsPerRun(200, func() {
			for _, at := range times {
				_, _ = c.RuleSetAt(1, at)
			}
		})
		if allocs != 0 {
			t.Errorf("RuleSetAt allocates %v per run", allocs)
		}
		db.Mu.Lock()
		defer db.Mu.Unlock()
		if len(db.Statements) != stmts {
			t.Errorf("RuleSetAt ran statements: %v", db.Statements[stmts:])
		}
	})
}

// Factless rows (identity only, carried over from the former catalog) hold no rule facts and are not a version.
func TestRuleHistorySkipsFactlessAndTombstoneRows(t *testing.T) {
	c := NewCatalog()
	cur := ormtest.HistPerp(ormtest.UtcMS(2024, 1, 1), 100, 0.001)
	if err := c.CacheChecked(cur); err != nil {
		t.Fatal(err)
	}
	bare := &orm.Instrument{ID: 1, Ver: 0, Scope: "binance", Symbol: "BTC/USDT:USDT", Asset: banexg.AssetCrypto, Kind: orm.KindPerp,
		Base: "BTC", Quote: "USDT", Settle: "USDT"}
	rows := []instrumentVersion{{Instrument: bare}, {Instrument: cur}, {Instrument: ormtest.HistPerp(ormtest.UtcMS(2025, 1, 1), 1, 0), deleted: true}}
	report := c.setRuleHistory(rows, RuleHistoryPolicy{BeforeFirst: RulesBeforeFirstEarliest})
	if report.Versions != 1 || report.FirstVerMS != ormtest.UtcMS(2024, 1, 1) {
		t.Fatalf("report = %+v", report)
	}
	if got := notionalVerdict(t, c, ormtest.UtcMS(2010, 1, 1), 5000, 0.001); got != rule.BelowMinNotional {
		t.Fatalf("before the first fact-bearing version the earliest applies: %v", got)
	}
}

// (a) of the live path: every fact change the venue reports, rule facts included, becomes a dated version, and the
// versions are what a backtest reads.
func TestSyncVenueWritesDatedVersionForEveryRuleFactChange(t *testing.T) {
	mutations := []struct {
		name   string
		change func(m *banexg.Market)
		check  func(t *testing.T, ins *orm.Instrument)
	}{
		{"min notional", func(m *banexg.Market) { m.Limits.Cost.Min = 100 }, func(t *testing.T, ins *orm.Instrument) {
			if ins.Rules.MinNotional != 100 {
				t.Errorf("min notional = %v", ins.Rules.MinNotional)
			}
		}},
		{"min quantity", func(m *banexg.Market) { m.Limits.Amount.Min = 0.01 }, func(t *testing.T, ins *orm.Instrument) {
			if ins.MinQty != 0.01 {
				t.Errorf("min qty = %v", ins.MinQty)
			}
		}},
		{"max leverage", func(m *banexg.Market) { m.Limits.Leverage.Max = 50 }, func(t *testing.T, ins *orm.Instrument) {
			if ins.MaxLeverage != 50 {
				t.Errorf("max leverage = %v", ins.MaxLeverage)
			}
		}},
		{"fees", func(m *banexg.Market) { m.Taker = 0.0004; m.Maker = 0.0001 }, func(t *testing.T, ins *orm.Instrument) {
			if ins.Taker != 0.0004 || ins.Maker != 0.0001 {
				t.Errorf("fees = %v/%v", ins.Maker, ins.Taker)
			}
		}},
		{"tick", func(m *banexg.Market) { m.Precision = ormtest.InsTickPrec(0.001, 0.5) }, func(t *testing.T, ins *orm.Instrument) {
			if ins.Tick != 0.5 {
				t.Errorf("tick = %v", ins.Tick)
			}
		}},
	}
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, db := newMemCatalog(t, quest, "binance")
		venue := ormtest.NewFakeVenue("binance", ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"))
		venue.Markets["BTC/USDT:USDT"].Limits.Cost.Min = 5
		syncVenue(t, c, venue, SyncOptions{NowMS: 1000})
		sid := c.Get("binance", "BTC/USDT:USDT").ID
		count := 1
		for i, mut := range mutations {
			mut.change(venue.Markets["BTC/USDT:USDT"])
			report := syncVenue(t, c, venue, SyncOptions{NowMS: int64(2000 + i)})
			if report.Updated != 1 {
				t.Fatalf("%s: sync = %+v, want one updated version", mut.name, report)
			}
			count++
			vers := db.Versions(sid)
			if len(vers) != count {
				t.Fatalf("%s: %d stored versions, want %d", mut.name, len(vers), count)
			}
			last, prev := vers[len(vers)-1].Ins, vers[len(vers)-2].Ins
			if last.Ver <= prev.Ver {
				t.Fatalf("%s: the new version %d is not dated after %d", mut.name, last.Ver, prev.Ver)
			}
			mut.check(t, last)
			if again := syncVenue(t, c, venue, SyncOptions{NowMS: int64(3000 + i)}); again.Updated != 0 {
				t.Fatalf("%s: an unchanged venue wrote %+v", mut.name, again)
			}
		}
		// the versions are what the history reads: the first one still has the original facts
		if _, err := c.LoadRuleHistory(context.Background(), RuleHistoryPolicy{BeforeFirst: RulesBeforeFirstEarliest}); err != nil {
			t.Fatal(err)
		}
		sets, setsErr := c.RuleSetsOf(sid) // the before-first entry, then every stored version, oldest first
		if setsErr != nil || len(sets) != count+1 {
			t.Fatalf("RuleSetsOf = %d sets, %v; want %d", len(sets), setsErr, count+1)
		}
		if first, last := sets[1].Sizing().MinNotional, sets[len(sets)-1].Sizing().MinNotional; first != 5 || last != 100 {
			t.Fatalf("min notional at the first/last version = %v/%v", first, last)
		}
		if sets[1].Sizing().Tick != 0.1 || sets[len(sets)-1].Sizing().Tick != 0.5 {
			t.Fatalf("tick at the first/last version = %v/%v", sets[1].Sizing().Tick, sets[len(sets)-1].Sizing().Tick)
		}
	})
}

func TestParseRuleVersions(t *testing.T) {
	yamlText := `
venue: binance
rules:
  - {symbol: "BTC/USDT:USDT", from: 2019-09-13, tick: 0.1, min_qty: 0.001, min_notional: 5}
  - symbol: "BTC/USDT:USDT"
    from: "2023-07-18T00:00:00Z"
    min_notional: 100
  - {venue: okx, symbol: "ETH/USDT:USDT", from: 1546300800000, lot: 0.01}
`
	csvText := "venue,symbol,from,tick,min_qty,min_notional\n" +
		"binance,BTC/USDT:USDT,2019-09-13,0.1,0.001,5\n" +
		"binance,BTC/USDT:USDT,2023-07-18T00:00:00Z,,,100\n"
	fromYAML, err := ParseRuleVersions([]byte(yamlText), "yaml", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(fromYAML) != 3 || fromYAML[0].Venue != "binance" || fromYAML[2].Venue != "okx" ||
		fromYAML[0].FromMS != ormtest.UtcMS(2019, 9, 13) || fromYAML[1].FromMS != ormtest.UtcMS(2023, 7, 18) || fromYAML[2].FromMS != 1546300800000 {
		t.Fatalf("yaml rows = %+v", fromYAML)
	}
	if f := fromYAML[0].Facts; *f.Tick != 0.1 || *f.MinQty != 0.001 || *f.MinNotional != 5 || f.Lot != nil {
		t.Fatalf("facts of the first row = %+v", f)
	}
	fromCSV, err := ParseRuleVersions([]byte(csvText), "", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(fromCSV) != 2 || fromCSV[1].FromMS != ormtest.UtcMS(2023, 7, 18) || fromCSV[1].Facts.Tick != nil || *fromCSV[1].Facts.MinNotional != 100 {
		t.Fatalf("csv rows = %+v", fromCSV)
	}
	bad := []struct{ name, format, text, want string }{
		{"unknown yaml key", "yaml", "rules:\n  - {symbol: A, venue: v, from: 2020-01-01, min_notionl: 1}", "min_notionl"},
		{"missing from", "yaml", "rules:\n  - {symbol: A, venue: v}", "from is required"},
		{"missing venue", "yaml", "rules:\n  - {symbol: A, from: 2020-01-01}", "venue and symbol"},
		{"negative", "yaml", "rules:\n  - {symbol: A, venue: v, from: 2020-01-01, tick: -1}", "tick must be"},
		{"csv unknown column", "csv", "symbol,from,foo\nA,2020-01-01,1", "unknown column"},
		{"csv no from", "csv", "symbol,tick\nA,1", `"from" is required`},
		{"csv bad number", "csv", "venue,symbol,from,tick\nv,A,2020-01-01,abc", "tick"},
		{"unknown format", "toml", "", "unknown format"},
	}
	for _, tc := range bad {
		if _, err := ParseRuleVersions([]byte(tc.text), tc.format, ""); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", tc.name, err, tc.want)
		}
	}
}

// importFixture is an instrument whose only stored version is dated 2026-01-01 (today's facts).
func importFixture(t *testing.T, quest bool) (*Catalog, *ormtest.MemInstrumentDB, *CatalogQueries) {
	t.Helper()
	c, db := newMemCatalog(t, quest, "binance")
	seedMemCatalog(t, c, db, ormtest.HistPerp(ormtest.UtcMS(2026, 1, 1), 100, 0.001))
	return c, db, memCatalogQueries(t, c)
}

func importSpecs(t *testing.T) []RuleVersionSpec {
	t.Helper()
	specs, err := ParseRuleVersions([]byte(`
venue: binance
rules:
  - {symbol: "BTC/USDT:USDT", from: 2019-09-13, min_notional: 5}
  - {symbol: "BTC/USDT:USDT", from: 2023-07-18, min_notional: 100, tick: 0.1}
  - {symbol: "BTC/USDT:USDT", from: 2021-03-01, min_notional: 5, taker: 0.0004}
  - {symbol: "NOPE/USDT", from: 2021-03-01, tick: 1}
`), "yaml", "")
	if err != nil {
		t.Fatal(err)
	}
	return specs
}

func TestImportRuleVersionsWritesDatedHistory(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, db, cq := importFixture(t, quest)
		ctx := context.Background()
		before := c.BySID(1)

		dry, err := cq.ImportRuleVersions(ctx, importSpecs(t), true)
		if err != nil || dry.Written != 3 || db.InsWrites != 0 {
			t.Fatalf("dry run = %+v, %v (writes %d)", dry, err, db.InsWrites)
		}
		report, err := cq.ImportRuleVersions(ctx, importSpecs(t), false)
		if err != nil {
			t.Fatal(err)
		}
		// the 2023 row repeats the 2021 facts apart from the notional (5 -> 100): three rows, three versions
		if report.Rows != 4 || report.Instruments != 1 || report.Written != 3 || len(report.Unknown) != 1 || len(report.Rejected) != 0 {
			t.Fatalf("report = %+v", report)
		}
		versions, err := On(cq.Queries).ListInstrumentVersions(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(versions) != 4 {
			t.Fatalf("%d stored versions, want 3 imported + the stored one", len(versions))
		}
		wantMin := []float64{5, 5, 100, 100}
		wantTaker := []float64{0.0005, 0.0004, 0.0004, 0.0005}
		for i, v := range versions {
			if i > 0 && v.Ver <= versions[i-1].Ver {
				t.Fatalf("versions are not ascending: %+v", versions)
			}
			if v.Rules.MinNotional != wantMin[i] {
				t.Errorf("version %d min notional = %v, want %v", i, v.Rules.MinNotional, wantMin[i])
			}
			// the 2021 row sets the taker fee; the version after it inherits it, the stored 2026 one keeps its own
			if v.Taker != wantTaker[i] {
				t.Errorf("version %d taker = %v, want %v", i, v.Taker, wantTaker[i])
			}
		}
		if versions[0].Ver != ormtest.UtcMS(2019, 9, 13)*1000 {
			t.Errorf("first version is dated %d", versions[0].Ver)
		}
		// the current version and the catalog are untouched
		if cur := c.BySID(1); !cur.SameFacts(before) || cur.Ver != before.Ver {
			t.Error("the catalog's current version changed")
		}
		if last := versions[len(versions)-1]; !last.SameFacts(before) || last.Ver != before.Ver {
			t.Errorf("the stored current version changed: %+v", last)
		}
		// importing the same file again writes nothing
		writes := db.InsWrites
		again, err := cq.ImportRuleVersions(ctx, importSpecs(t), false)
		if err != nil || again.Written != 0 || again.Unchanged != 3 || db.InsWrites != writes {
			t.Fatalf("second import = %+v, %v (writes %d -> %d)", again, err, writes, db.InsWrites)
		}
		// a backtest reads them
		if _, err := c.LoadRuleHistory(ctx, RuleHistoryPolicy{}); err != nil {
			t.Fatal(err)
		}
		if got := notionalVerdict(t, c, ormtest.UtcMS(2020, 1, 1), 5000, 0.001); got != rule.OK {
			t.Errorf("2020 (min notional 5): %v", got)
		}
		if got := notionalVerdict(t, c, ormtest.UtcMS(2024, 1, 1), 5000, 0.001); got != rule.BelowMinNotional {
			t.Errorf("2024 (min notional 100): %v", got)
		}
	})
}

func TestImportRuleVersionsRejectsRowsNotBeforeTheCurrentVersion(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		_, db, cq := importFixture(t, quest)
		specs, err := ParseRuleVersions([]byte("venue,symbol,from,min_notional\nbinance,BTC/USDT:USDT,2026-01-01,7\nbinance,BTC/USDT:USDT,2027-01-01,7\nbinance,BTC/USDT:USDT,2025-01-01,7\n"), "csv", "")
		if err != nil {
			t.Fatal(err)
		}
		report, err := cq.ImportRuleVersions(context.Background(), specs, false)
		if err != nil {
			t.Fatal(err)
		}
		if report.Written != 1 || len(report.Rejected) != 2 {
			t.Fatalf("report = %+v, want the 2025 row written and the other two rejected", report)
		}
		if got := len(db.Versions(1)); got != 2 {
			t.Fatalf("%d stored versions", got)
		}
	})
}

// QuestDB: the call returns after the rows are visible; a visibility timeout is an error that keeps the written
// rows, and a retry after the WAL caught up writes nothing.
func TestImportRuleVersionsQuestWaitsForVisibility(t *testing.T) {
	t.Run("polls until visible", func(t *testing.T) {
		c, db, cq := importFixture(t, true)
		fastQuestWaits(c, 5*time.Second)
		polls := 0
		countQuestPolls(c, &polls)
		db.Lag = 4
		report, err := cq.ImportRuleVersions(context.Background(), importSpecs(t), false)
		if err != nil || report.Written != 3 {
			t.Fatalf("import with a lagging WAL = %+v, %v", report, err)
		}
		if polls < 4 {
			t.Fatalf("polled %d times, want the wait to outlast the lag", polls)
		}
		for _, v := range db.Versions(1) {
			if v.Wait != 0 {
				t.Fatalf("a row is still invisible after the call returned: %+v", v)
			}
		}
	})
	t.Run("timeout keeps the rows", func(t *testing.T) {
		c, db, cq := importFixture(t, true)
		fastQuestWaits(c, 30*time.Millisecond)
		db.Lag = -1
		report, err := cq.ImportRuleVersions(context.Background(), importSpecs(t), false)
		if err == nil || !strings.Contains(err.Error(), "not visible before timeout") || !strings.Contains(err.Error(), "instrument_q") {
			t.Fatalf("import with an invisible WAL = %+v, %v; want the visibility timeout", report, err)
		}
		if got := len(db.Versions(1)); got != 4 {
			t.Fatalf("%d versions after the timeout, want the written ones kept", got)
		}
		for _, sql := range db.Statements {
			if !strings.HasPrefix(sql, "INSERT INTO instrument_q (") {
				t.Fatalf("the timeout path ran a destructive or foreign statement: %s", sql)
			}
		}
		// the rows are not rolled back and not rewritten once they are visible
		db.ShowPending()
		writes := db.InsWrites
		report, err = cq.ImportRuleVersions(context.Background(), importSpecs(t), false)
		if err != nil || report.Written != 0 || db.InsWrites != writes {
			t.Fatalf("retry = %+v, %v (writes %d -> %d)", report, err, writes, db.InsWrites)
		}
	})
}

// Binding markets or rule profiles after the history was loaded must not turn a backtest's dated rules into
// today's: the stored versions survive and are recompiled under the new profiles.
func TestRuleHistorySurvivesRebinding(t *testing.T) {
	ormtest.EachBackend(t, func(t *testing.T, quest bool) {
		c, _ := histCatalog(t, quest)
		if _, err := c.LoadRuleHistory(context.Background(), RuleHistoryPolicy{BeforeFirst: RulesBeforeFirstEarliest}); err != nil {
			t.Fatal(err)
		}
		at := ormtest.UtcMS(2023, 5, 1) // the 2023 version has a 10 USDT minimum notional, 2025 has 100
		before, err := c.RuleSetAt(1, at)
		if err != nil {
			t.Fatal(err)
		}
		if got := before.CheckNotional(20000, 0.001); got != rule.OK {
			t.Fatalf("2023 version: a 20 USDT order = %v, want ok", got)
		}
		c.BindMarkets(&exgmarket.Markets{})
		c.SetRuleProfiles(nil, nil)
		if !c.HasRuleHistory() {
			t.Fatal("rebinding dropped the rule history")
		}
		after, err := c.RuleSetAt(1, at)
		if err != nil {
			t.Fatal(err)
		}
		if got := after.CheckNotional(20000, 0.001); got != rule.OK {
			t.Fatalf("after rebinding a 2023 order is judged by today's rules: %v", got)
		}
		if cur, _ := c.RuleSet(1); cur.CheckNotional(20000, 0.001) == rule.OK {
			t.Fatal("test premise: the current rules reject a 20 USDT order")
		}
	})
}

// The status of a stored version is that of the day the master wrote it: a symbol delisted today was tradable
// before, so the relaxed before-first entry must not refuse historical orders. It does from the delist time on.
func TestRuleHistoryBeforeFirstDropsLaterStatus(t *testing.T) {
	c, _ := histCatalog(t, false)
	ver := ormtest.HistPerp(ormtest.UtcMS(2026, 1, 1), 5, 0.001)
	ver.Status, ver.DelistMs = rule.StatusSuspended, ormtest.UtcMS(2025, 10, 1)
	open := func(policy string, atMS int64) rule.Reason {
		t.Helper()
		if _, err := c.SetRuleVersions([]*orm.Instrument{ver}, RuleHistoryPolicy{BeforeFirst: policy}); err != nil {
			t.Fatal(err)
		}
		rs, err := c.RuleSetAt(1, atMS)
		if err != nil {
			t.Fatal(err)
		}
		return rs.CanOpen(rule.Buy)
	}
	if got := open(RulesBeforeFirstRelaxed, ormtest.UtcMS(2023, 1, 1)); got != rule.OK {
		t.Fatalf("before the delist time: %v", got)
	}
	for _, at := range []int64{ver.DelistMs, ormtest.UtcMS(2025, 12, 1), ormtest.UtcMS(2026, 2, 1)} {
		if got := open(RulesBeforeFirstRelaxed, at); got != rule.Suspended {
			t.Fatalf("at %d: %v, want suspended", at, got)
		}
	}
	if got := open(RulesBeforeFirstEarliest, ormtest.UtcMS(2023, 1, 1)); got != rule.Suspended {
		t.Fatalf("earliest applies the stored version unchanged: %v", got)
	}
}
