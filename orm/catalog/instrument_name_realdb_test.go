package catalog

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

func TestRealDBQuestInstrumentNames(t *testing.T) {
	st, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBInstrumentNames(t, st, dataDir)
}

func TestRealDBTimescaleInstrumentNames(t *testing.T) {
	st, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	realDBInstrumentNames(t, st, dataDir)
}

// realDBInstrumentNames syncs a venue whose markets carry display names, then reads the names back right after
// each write (QuestDB: the write returns only when its versions are readable), repeats the sync (nothing is
// rewritten), changes a name and adds a user name.
func realDBInstrumentNames(t *testing.T, st *ormStorage.Storage, dataDir string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	run := ormtest.RealDBRunID()
	venueID := "nm" + run
	allocator := NewSIDAllocatorForStorage(st.Identity(), dataDir)
	moutai, other := "MT"+run, "OT"+run
	table := func(zh string) []*banexg.Market {
		a := ormtest.ListedStockMarket(moutai, "", 0.01)
		a.SetName(banexg.LangZh, zh)
		a.SetName(banexg.LangEn, "Moutai")
		b := ormtest.ListedStockMarket(other, "", 0.01)
		b.SetName(banexg.LangZh, "其他")
		c := ormtest.ListedStockMarket("NN"+run, "", 0.01) // no names: nothing is stored
		return []*banexg.Market{a, b, c}
	}
	sync := func(zh string) (*Catalog, *MarketSyncReport) {
		t.Helper()
		venue := ormtest.NewMarketVenue(venueID, "", table(zh)...)
		markets := &exgmarket.Markets{}
		markets.AddMarket(&exgmarket.MarketCtx{Label: "stocks", Assets: []string{banexg.AssetStock}, Accounts: []string{config.DefAcc}}, venue, venue)
		c := NewCatalogWithStorage(st, allocator, venueID)
		if err := BindExSymbolRecoveryDir(c, dataDir); err != nil {
			t.Fatal(err)
		}
		c.BindMarkets(markets)
		reports, err := c.SyncMarkets(ctx, markets, MarketSyncOptions{NowMS: 1000})
		if err != nil {
			t.Fatal(err)
		}
		return c, reports[0]
	}
	names := func(c *Catalog, source string) map[string]string {
		t.Helper()
		q, conn, err := c.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
		rows, lerr := On(q).ListInstrumentNames(ctx, nil, source)
		if lerr != nil {
			t.Fatal(lerr)
		}
		out := map[string]string{}
		for _, r := range rows {
			ins := c.BySID(r.Sid)
			if ins == nil {
				continue // a name of another test's instrument
			}
			if r.Source != source {
				t.Fatalf("source filter %q returned %q", source, r.Source)
			}
			out[ins.Symbol+"|"+r.Lang] = r.Name
		}
		return out
	}

	c, report := sync("贵州茅台")
	if report.NamesWritten != 3 {
		t.Fatalf("first sync wrote %d names, want 3", report.NamesWritten)
	}
	want := map[string]string{moutai + "|zh": "贵州茅台", moutai + "|en": "Moutai", other + "|zh": "其他"}
	if got := names(c, venueID); !mapsEqual(got, want) {
		t.Fatalf("names after sync = %v, want %v", got, want)
	}
	if c, report = sync("贵州茅台"); report.NamesWritten != 0 {
		t.Fatalf("repeated sync wrote %d names, want 0", report.NamesWritten)
	}
	if c, report = sync("茅台"); report.NamesWritten != 1 {
		t.Fatalf("a changed name wrote %d rows, want 1", report.NamesWritten)
	}
	want[moutai+"|zh"] = "茅台"
	if got := names(c, venueID); !mapsEqual(got, want) {
		t.Fatalf("names after change = %v, want %v", got, want)
	}

	// a user name is a row of its own source; the venue's names stay
	sid := c.Get(venueID, moutai)
	if sid == nil {
		sid = c.ByAlias(venueID, moutai)
	}
	q, conn, err := c.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if n, serr := On(q).SaveInstrumentNames(ctx, NameSourceUser, []InstrumentName{{Sid: sid.ID, Lang: banexg.LangZh, Name: "我的茅台"}}, 2000); serr != nil || n != 1 {
		t.Fatalf("save user name: %d %v", n, serr)
	}
	if n, _ := On(q).SaveInstrumentNames(ctx, NameSourceUser, []InstrumentName{{Sid: sid.ID, Lang: banexg.LangZh, Name: "我的茅台"}}, 3000); n != 0 {
		t.Fatalf("an unchanged user name wrote %d rows", n)
	}
	rows, lerr := On(q).ListInstrumentNames(ctx, []int32{sid.ID}, "")
	if lerr != nil {
		t.Fatal(lerr)
	}
	var seen []string
	for _, r := range rows {
		seen = append(seen, r.Source+"|"+r.Lang+"|"+r.Name)
	}
	slices.Sort(seen)
	wantRows := []string{NameSourceUser + "|zh|我的茅台", venueID + "|en|Moutai", venueID + "|zh|茅台"}
	slices.Sort(wantRows)
	if !slices.Equal(seen, wantRows) {
		t.Fatalf("rows of sid %d = %v, want %v", sid.ID, seen, wantRows)
	}
	if _, serr := On(q).SaveInstrumentNames(ctx, "", []InstrumentName{{Sid: sid.ID, Lang: "zh", Name: "x"}}, 1); serr == nil {
		t.Fatal("an empty source must be refused")
	}
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// A read-only storage refuses the write of names on both backends.
func TestRealDBInstrumentNamesRefusedOnReadOnlyStorage(t *testing.T) {
	for _, c := range []struct{ env, dbType string }{{ormtest.RealDBQuestEnv, "questdb"}, {ormtest.RealDBPgEnv, "timescale"}} {
		t.Run(c.dbType, func(t *testing.T) {
			_, dataDir := storagetest.RealDBOpen(t, c.env, c.dbType)
			cfg, _ := ormtest.RealDBConfig(t, c.env, c.dbType)
			ctx := context.Background()
			ro, err := ormStorage.OpenStorage(ctx, cfg, dataDir, ormStorage.ReadOnly())
			if err != nil {
				t.Fatal(err)
			}
			defer ro.Close()
			q := ro.NewQueries(ro.Pool())
			if _, serr := On(q).SaveInstrumentNames(ctx, "ro"+ormtest.RealDBRunID(), []InstrumentName{{Sid: 1, Lang: "zh", Name: "x"}}, 1); !errors.Is(serr, orm.ErrReadOnly) {
				t.Fatalf("err = %v, want orm.ErrReadOnly", serr)
			}
			if _, lerr := On(q).ListInstrumentNames(ctx, []int32{1}, ""); lerr != nil {
				t.Fatalf("a read-only storage still reads names: %v", lerr)
			}
		})
	}
}
