package catalog

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestRealDBQuestRuleHistory(t *testing.T) {
	storage, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBRuleHistory(t, storage, dataDir)
}

func TestRealDBTimescaleRuleHistory(t *testing.T) {
	storage, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	realDBRuleHistory(t, storage, dataDir)
}

// realDBRuleHistory stores an instrument, imports dated rule versions before its first version through the CLI path
// (CatalogQueries.ImportRuleVersions) and reads the history back with a catalog that has seen none of the writes.
func realDBRuleHistory(t *testing.T, storage *ormStorage.Storage, dataDir string) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	run := ormtest.RealDBRunID()
	scope := "rh" + run
	allocator := NewSIDAllocatorForStorage(storage.Identity(), dataDir)
	newCatalog := func() (*Catalog, *CatalogQueries) {
		t.Helper()
		c := NewCatalogWithStorage(storage, allocator, scope)
		if err := BindExSymbolRecoveryDir(c, dataDir); err != nil {
			t.Fatal(err)
		}
		pq, conn, err := c.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(conn.Release)
		return c, NewCatalogQueries(On(pq).WithSeriesCatalog(c), c)
	}
	c, cq := newCatalog()
	base := ormtest.HistPerp(ormtest.UtcMS(2026, 1, 1), 100, 0.001)
	base.ID, base.Ver, base.Scope = 0, 0, scope
	if err := c.EnsureInstruments(context.Background(), []*orm.Instrument{base}); err != nil {
		t.Fatalf("EnsureInstruments: %v", err)
	}
	stored := c.Get(scope, base.Symbol)
	if stored == nil || stored.ID <= 0 {
		t.Fatalf("instrument was not stored: %+v", stored)
	}
	// a live fact change is a dated version, written after the first one
	changed := stored.Clone()
	changed.Rules.MinNotional = 120
	if written, err := cq.SaveInstrument(ctx, changed); err != nil || !written {
		t.Fatalf("SaveInstrument = %v, %v; want a new version", written, err)
	}
	specs, err := ParseRuleVersions([]byte("symbol,from,min_notional,tick\n"+
		base.Symbol+",2019-09-13,5,0.1\n"+base.Symbol+",2023-07-18,100,\n"), "csv", scope)
	if err != nil {
		t.Fatal(err)
	}
	report, err := cq.ImportRuleVersions(ctx, specs, false)
	if err != nil || report.Written != 2 || len(report.Rejected) != 0 {
		t.Fatalf("ImportRuleVersions = %+v, %v", report, err)
	}
	again, err := cq.ImportRuleVersions(ctx, specs, false)
	if err != nil || again.Written != 0 || again.Unchanged != 2 {
		t.Fatalf("second import = %+v, %v; want nothing written", again, err)
	}

	fresh, freshQ := newCatalog()
	if err := freshQ.LoadVenue(context.Background(), scope); err != nil {
		t.Fatal(err)
	}
	versions, err := On(freshQ.Queries).ListInstrumentVersions(ctx, stored.ID)
	if err != nil || len(versions) != 4 {
		t.Fatalf("stored versions = %d, %v; want the two imported, the first and the changed one", len(versions), err)
	}
	for i := 1; i < len(versions); i++ {
		if versions[i].Ver <= versions[i-1].Ver {
			t.Fatalf("versions out of order: %d then %d", versions[i-1].Ver, versions[i].Ver)
		}
	}
	if cur := fresh.Get(scope, base.Symbol); cur == nil || cur.Rules.MinNotional != 120 {
		t.Fatalf("the current version after the import = %+v, want the live change (120) to stay current", cur)
	}
	if _, loadErr := fresh.LoadRuleHistory(ctx, RuleHistoryPolicy{}); loadErr != nil {
		t.Fatal(loadErr)
	}
	verdict := func(at int64, price float64) rule.Reason {
		rs, err := fresh.RuleSetAt(stored.ID, at)
		if err != nil {
			t.Fatal(err)
		}
		return rs.CheckNotional(price, 0.001)
	}
	if verdict(ormtest.UtcMS(2021, 1, 1), 5000) != rule.OK || verdict(ormtest.UtcMS(2024, 1, 1), 5000) != rule.BelowMinNotional ||
		verdict(ormtest.UtcMS(2010, 1, 1), 1000) != rule.OK || verdict(time.Now().UnixMilli()+86_400_000, 130_000) != rule.OK ||
		verdict(time.Now().UnixMilli()+86_400_000, 110_000) != rule.BelowMinNotional {
		t.Fatal("the rules read from the database do not follow the dated versions")
	}
}
