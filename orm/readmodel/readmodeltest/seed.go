// Package readmodeltest seeds a real database with the data the read-model tests read back: instruments of every
// asset class, an alias, coverage spans and a trading calendar. Test code only.
package readmodeltest

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/exg/calendarsync"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/calendarstore"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
)

// Seeded is what Seed wrote: a run-unique scope with the fixture instruments of every asset class.
type Seeded struct {
	Scope      string
	CalendarID string
	Sids       map[string]int32 // symbol -> sid
	// Names of the stock 600519.SH as the read model must choose them: lang -> {name, source}.
	Names map[string][2]string
	// Catalog holds the seeded instruments: a handle bound to it (catalog.On(q).WithCatalog) resolves each sid's
	// bar family when writing series.
	Catalog *catalog.Catalog
}

// Seed writes a run-unique scope through the write paths of the runtime and returns its identities. The stock
// 600519.SH follows the calendar CalendarID, has the alias of one source and three coverage spans of bar_stock_1d and
// bar_stock_1h. It also has display names: zh and en from the venue (source = Scope), en from a second venue
// and a user zh name, so the zh name is the user's and the en name the instrument's own venue's.
func Seed(ctx context.Context, t *testing.T, st *storage.Storage, dataDir string) *Seeded {
	t.Helper()
	run := ormtest.RealDBRunID()
	seed := &Seeded{Scope: "rm" + run, CalendarID: "cal" + run, Sids: map[string]int32{}}
	allocator := catalog.NewSIDAllocatorForStorage(st.Identity(), dataDir)
	cat := catalog.NewCatalogWithStorage(st, allocator, seed.Scope)
	seed.Catalog = cat
	if err := catalog.BindExSymbolRecoveryDir(cat, dataDir); err != nil {
		t.Fatal(err)
	}
	wq, conn, err := cat.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()

	var adds []*orm.Instrument
	for _, fx := range ormtest.InstrumentFixtures() {
		ins, err := orm.NewInstrument(fx.Venue, fx.Info, fx.Market)
		if err != nil {
			t.Fatal(err)
		}
		ins.Scope = seed.Scope
		if ins.Symbol == "600519.SH" {
			ins.CalendarID = seed.CalendarID
		}
		adds = append(adds, ins)
	}
	if err := cat.EnsureInstruments(ctx, adds); err != nil {
		t.Fatalf("EnsureInstruments: %v", err)
	}
	for _, ins := range adds {
		seed.Sids[ins.Symbol] = cat.Get(seed.Scope, ins.Symbol).ID
	}
	stock := seed.Sids["600519.SH"]
	cq := catalog.On(wq).WithCatalog(cat)
	if err := cq.SaveAliases(ctx, []*orm.SymbolAlias{{Sid: stock, Source: "src" + run, RawID: "RAW" + run, StartMs: 0}}); err != nil {
		t.Fatalf("SaveAliases: %v", err)
	}

	user := "user"
	seed.Names = map[string][2]string{"zh": {"茅台自定", user}, "en": {"Kweichow Moutai", seed.Scope}}
	otherVenue := "other" + run
	for source, items := range map[string][]catalog.InstrumentName{
		seed.Scope:             {{Sid: stock, Lang: "zh", Name: "贵州茅台"}, {Sid: stock, Lang: "en", Name: "Kweichow Moutai"}},
		otherVenue:             {{Sid: stock, Lang: "en", Name: "Moutai Alt"}},
		catalog.NameSourceUser: {{Sid: stock, Lang: "zh", Name: "茅台自定"}},
	} {
		if _, err := catalog.On(wq).SaveInstrumentNames(ctx, source, items, 1000); err != nil {
			t.Fatalf("SaveInstrumentNames(%s): %v", source, err)
		}
	}

	sq := series.On(wq)
	for _, span := range []struct {
		table, tf   string
		start, stop int64
		has         bool
	}{{"bar_stock_1d", "1d", 1_000_000, 5_000_000, true}, {"bar_stock_1d", "1d", 5_000_000, 6_000_000, false}, {"bar_stock_1h", "1h", 0, 3_600_000, true}} {
		if err := sq.UpdateSRanges(ctx, stock, span.table, span.tf, span.start, span.stop, span.has); err != nil {
			t.Fatalf("UpdateSRanges: %v", err)
		}
	}

	day := func(date int32, startMs int64) calendar.Day {
		return calendar.Day{Date: date, Sessions: []calendar.Session{{Kind: calendar.KindRegular, Start: startMs, End: startMs + 3_600_000}}}
	}
	base := time.Date(2026, 1, 5, 1, 30, 0, 0, time.UTC).UnixMilli()
	_, saveErr := calendarstore.On(wq).SaveCalendar(ctx, &calendarsync.CalendarUpdate{
		ID: seed.CalendarID, TZ: "Asia/Shanghai", Source: calendarsync.CalendarSourceProvider, From: 20260105, To: 20260109,
		Days: []calendar.Day{day(20260105, base), day(20260106, base+86_400_000), day(20260108, base+3*86_400_000)},
	})
	if saveErr != nil {
		t.Fatalf("SaveCalendar: %v", saveErr)
	}
	return seed
}
