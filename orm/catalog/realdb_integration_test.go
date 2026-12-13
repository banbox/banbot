package catalog

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
)

func TestRealDBQuestInstrumentRoundTrip(t *testing.T) {
	storage, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBInstrumentRoundTrip(t, storage, dataDir)
}

func TestRealDBTimescaleInstrumentRoundTrip(t *testing.T) {
	storage, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	realDBInstrumentRoundTrip(t, storage, dataDir)
}

// realDBInstrumentRoundTrip stores the instrument fixtures of every asset class through the path a runtime uses
// (a storage-bound catalog with a recovery directory), then reads them back with catalogs that have seen nothing.
func realDBInstrumentRoundTrip(t *testing.T, storage *ormStorage.Storage, dataDir string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	run := ormtest.RealDBRunID()
	scope, source := "rdb"+run, "src"+run
	allocator := NewSIDAllocatorForStorage(storage.Identity(), dataDir)
	newCatalog := func(venue string) (*Catalog, *CatalogQueries) {
		t.Helper()
		c := NewCatalogWithStorage(storage, allocator, venue)
		if err := BindExSymbolRecoveryDir(c, dataDir); err != nil {
			t.Fatal(err)
		}
		pq, conn, err := c.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(conn.Release)
		return c, On(pq).WithCatalog(c)
	}

	var adds, wants []*orm.Instrument
	seen := make(map[string]bool)
	for _, fx := range ormtest.InstrumentFixtures() {
		ins, err := orm.NewInstrument(fx.Venue, fx.Info, fx.Market)
		if err != nil {
			t.Fatal(err)
		}
		if seen[ins.Symbol] {
			continue
		}
		seen[ins.Symbol] = true
		ins.Scope = scope // one scope unique to the run keeps reruns and other tests apart
		adds = append(adds, ins)
		wants = append(wants, ins.Clone())
	}
	c, cq := newCatalog(scope)
	if err := c.EnsureInstruments(context.Background(), adds); err != nil {
		t.Fatalf("EnsureInstruments: %v", err)
	}
	sids := make(map[int32]string)
	for _, want := range wants {
		got := c.Get(scope, want.Symbol)
		if got == nil || got.ID <= 0 || got.Ver <= 0 {
			t.Fatalf("%s was not stored: %+v", want.Symbol, got)
		}
		if other, dup := sids[got.ID]; dup {
			t.Fatalf("%s and %s share sid %d", other, want.Symbol, got.ID)
		}
		sids[got.ID] = want.Symbol
	}

	// a catalog that never saw the writes reads every fact back from the database
	fresh, freshQ := newCatalog(scope)
	if err := freshQ.LoadVenue(context.Background(), scope); err != nil {
		t.Fatalf("LoadVenue: %v", err)
	}
	if fresh.SymbolCount() != len(wants) {
		t.Fatalf("loaded %d instruments, want %d", fresh.SymbolCount(), len(wants))
	}
	for _, want := range wants {
		got := fresh.Get(scope, want.Symbol)
		if got == nil || got.ID != c.Get(scope, want.Symbol).ID {
			t.Fatalf("%s: loaded %+v, want sid %d", want.Symbol, got, c.Get(scope, want.Symbol).ID)
		}
		if !got.SameFacts(want) {
			t.Fatalf("%s: facts changed in the database\n got  %+v\n want %+v", want.Symbol, got, want)
		}
		spec, err := got.Spec()
		if err != nil {
			t.Fatal(err)
		}
		if wantSpec, _ := want.Spec(); !reflect.DeepEqual(spec, wantSpec) {
			t.Fatalf("%s: rule spec changed in the database\n got  %+v\n want %+v", want.Symbol, spec, wantSpec)
		}
	}
	listed, err := On(cq.Queries).ListInstruments(ctx, scope)
	if err != nil || len(listed) != len(wants) {
		t.Fatalf("ListInstruments = %d rows err=%v, want %d", len(listed), err, len(wants))
	}
	scopes, err := On(cq.Queries).ListScopes(ctx)
	if err != nil || !slices.Contains(scopes, scope) {
		t.Fatalf("ListScopes misses %s: err=%v", scope, err)
	}
	// ensuring a stored identity again returns its sid and writes nothing
	again := []*orm.Instrument{{Scope: scope, Symbol: wants[0].Symbol}}
	if err := fresh.EnsureInstruments(context.Background(), again); err != nil || again[0].ID != c.Get(scope, wants[0].Symbol).ID {
		t.Fatalf("stored identity ensured again = %+v err=%v", again[0], err)
	}

	// a changed fact writes a second version, an unchanged one writes nothing
	first := c.Get(scope, wants[0].Symbol)
	time.Sleep(5 * time.Millisecond)
	for range 2 {
		if err := cq.SetListMS(ctx, SetListMSParams{ID: first.ID, ListMs: 345600000}); err != nil {
			t.Fatalf("SetListMS: %v", err)
		}
	}
	history, err := On(cq.Queries).ListInstrumentVersions(ctx, first.ID)
	if err != nil || len(history) != 2 || history[0].Ver != first.Ver || history[1].Ver <= first.Ver ||
		history[0].ListMs != first.ListMs || history[1].ListMs != 345600000 {
		t.Fatalf("versions = %+v err=%v", history, err)
	}
	if at, err := On(cq.Queries).GetInstrumentAt(ctx, first.ID, first.Ver/1000); err != nil || at == nil || at.ListMs != first.ListMs {
		t.Fatalf("version at the insert = %+v err=%v", at, err)
	}
	if at, err := On(cq.Queries).GetInstrumentAt(ctx, first.ID, history[1].Ver/1000+1); err != nil || at == nil || at.ListMs != 345600000 {
		t.Fatalf("version at the update = %+v err=%v", at, err)
	}
	if got := c.BySID(first.ID); got == nil || got.Ver != history[1].Ver || got.ListMs != 345600000 {
		t.Fatalf("catalog was not published the new version: %+v", got)
	}

	// aliases
	a, b := c.Get(scope, wants[0].Symbol), c.Get(scope, wants[1].Symbol)
	aliases := []*orm.SymbolAlias{
		{Sid: a.ID, Source: source, RawID: "A1"},
		{Sid: a.ID, Source: source, RawID: "A2", StartMs: 1000, EndMs: 9000},
		{Sid: b.ID, Source: source, RawID: "B1"},
	}
	for range 2 { // the second save finds nothing to write
		if err := cq.SaveAliases(ctx, aliases); err != nil {
			t.Fatalf("SaveAliases: %v", err)
		}
	}
	stored, err := On(cq.Queries).ListAliases(ctx, source)
	if err != nil || !reflect.DeepEqual(stored, aliases) {
		t.Fatalf("stored aliases = %+v err=%v", stored, err)
	}
	moved := &orm.SymbolAlias{Sid: a.ID, Source: source, RawID: "A2", StartMs: 1000}
	if err := cq.SaveAliases(ctx, []*orm.SymbolAlias{moved}); err != nil {
		t.Fatal(err)
	}
	if stored, err = On(cq.Queries).ListAliases(ctx, source); err != nil || !reflect.DeepEqual(stored, []*orm.SymbolAlias{aliases[0], moved, aliases[2]}) {
		t.Fatalf("aliases after the upsert = %+v err=%v", stored, err)
	}
	// a venue sees the instruments it has an alias for, whatever their scope
	venue, venueQ := newCatalog(source)
	if err := venueQ.LoadVenue(context.Background(), source); err != nil {
		t.Fatal(err)
	}
	if venue.SymbolCount() != 2 {
		t.Fatalf("venue loaded %d instruments, want the two it has aliases for", venue.SymbolCount())
	}
	if got := venue.ResolveVenue(source, "B1"); got == nil || got.ID != b.ID || got.Scope != scope {
		t.Fatalf("alias B1 resolves to %+v, want sid %d", got, b.ID)
	}
	if got := venue.ByAliasAt(source, "A2", 5000); got == nil || got.ID != a.ID || got.ListMs != 345600000 {
		t.Fatalf("alias A2 resolves to %+v, want the current version of sid %d", got, a.ID)
	}
	if err := cq.DelAliases(ctx, aliases[2:]); err != nil {
		t.Fatalf("DelAliases: %v", err)
	}
	if stored, err = On(cq.Queries).ListAliases(ctx, source); err != nil || !reflect.DeepEqual(stored, []*orm.SymbolAlias{aliases[0], moved}) {
		t.Fatalf("aliases after the delete = %+v err=%v", stored, err)
	}

	// a deleted instrument leaves the live master and keeps its history
	last := c.Get(scope, wants[len(wants)-1].Symbol)
	if err := cq.DelInstrument(ctx, last.ID); err != nil {
		t.Fatalf("DelInstrument: %v", err)
	}
	if listed, err = On(cq.Queries).ListInstruments(ctx, scope); err != nil || len(listed) != len(wants)-1 ||
		slices.ContainsFunc(listed, func(i *orm.Instrument) bool { return i.ID == last.ID }) {
		t.Fatalf("ListInstruments after the delete = %d rows err=%v", len(listed), err)
	}
	if at, err := On(cq.Queries).GetInstrumentAt(ctx, last.ID, last.Ver/1000); err != nil || at == nil || at.Symbol != last.Symbol {
		t.Fatalf("history of the deleted instrument = %+v err=%v", at, err)
	}
}

// TestRealDBTimescaleLegacyCatalogCarryOver runs the migration section that creates the instrument master on a
// legacy exsymbol table with rows of every market type, in a schema of its own inside a rolled-back transaction.
func TestRealDBTimescaleLegacyCatalogCarryOver(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	tx, err := storage.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(context.Background()); err != nil {
			t.Errorf("rollback: %v", err)
		}
	}()
	exec := func(sql string) {
		t.Helper()
		if _, err := tx.Exec(ctx, sql, pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("%v\n%s", err, sql)
		}
	}
	schema := "rdb" + ormtest.RealDBRunID()
	exec(`CREATE SCHEMA ` + schema)
	exec(`SET LOCAL search_path TO ` + schema)
	exec(`CREATE TABLE exsymbol (id int4 NOT NULL PRIMARY KEY, exchange varchar(50) NOT NULL, exg_real varchar(50) NOT NULL DEFAULT '',
market varchar(20) NOT NULL, symbol varchar(50) NOT NULL, combined boolean NOT NULL DEFAULT false, list_ms int8 NOT NULL DEFAULT 0,
delist_ms int8 NOT NULL DEFAULT 0, agg_rules text NOT NULL DEFAULT '')`)
	exec(`INSERT INTO exsymbol (id, exchange, exg_real, market, symbol, combined, list_ms, delist_ms, agg_rules) VALUES
(1, 'binance', '', 'spot', 'BTC/USDT', false, 1000, 0, ''),
(2, 'binance', '', 'linear', 'BTC/USDT:USDT', false, 2000, 9000, '{"x":1}'),
(3, 'binance', '', 'inverse', 'BTC/USD:BTC', false, 0, 0, ''),
(4, 'binance', '', 'option', 'BTC/USDT:USDT-240329-60000-C', false, 0, 0, ''),
(9, 'china', 'XSHG', 'spot', '600000', true, 0, 0, '')`)
	var body string
	for _, section := range strings.Split(ormStorage.DdlPgMigrations, "-- version") {
		if _, rest, ok := strings.Cut(section, "\n"); ok && strings.Contains(rest, "CREATE TABLE IF NOT EXISTS public.instrument") {
			body = rest
		}
	}
	if body == "" {
		t.Fatal("no migration section creates the instrument master")
	}
	exec(strings.ReplaceAll(body, "public.", ""))

	q := ormStorage.NewWithStorage(&ormStorage.SubQueries{Db: tx, Storage: storage}, storage)
	type carried struct {
		Sid               int32
		Symbol, Scope     string
		Asset, Kind       string
		Inverse, Combined bool
		ListMs, DelistMs  int64
		AggRules          string
	}
	want := []carried{
		{1, "BTC/USDT", "binance", "crypto", orm.KindSpot, false, false, 1000, 0, ""},
		{2, "BTC/USDT:USDT", "binance", "crypto", orm.KindPerp, false, false, 2000, 9000, `{"x":1}`},
		{3, "BTC/USD:BTC", "binance", "crypto", orm.KindPerp, true, false, 0, 0, ""},
		{4, "BTC/USDT:USDT-240329-60000-C", "binance", "crypto", orm.KindOption, false, false, 0, 0, ""},
		{9, "600000", "XSHG", "crypto", orm.KindSpot, false, true, 0, 0, ""},
	}
	var got []carried
	for _, scope := range []string{"binance", "XSHG"} {
		// read with the production reader: the carried rows must scan into Instrument
		list, err := On(q).ListInstruments(ctx, scope)
		if err != nil {
			t.Fatalf("ListInstruments(%s): %v", scope, err)
		}
		for _, i := range list {
			got = append(got, carried{i.ID, i.Symbol, i.Scope, i.Asset, i.Kind, i.Inverse, i.Combined, i.ListMs, i.DelistMs, i.AggRules})
		}
	}
	slices.SortFunc(got, func(a, b carried) int { return int(a.Sid - b.Sid) })
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("carried instruments\n got  %+v\n want %+v", got, want)
	}
	aliases, err := On(q).ListAliases(ctx, "")
	if err != nil || len(aliases) != len(want) {
		t.Fatalf("carried aliases = %+v err=%v", aliases, err)
	}
	if china, err := On(q).ListAliases(ctx, "china"); err != nil || len(china) != 1 || china[0].Sid != 9 || china[0].RawID != "600000" {
		t.Fatalf("alias of the venue-listed instrument = %+v err=%v", china, err)
	}
	var versions, next int64
	if err := tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM instrument_ver), nextval('instrument_sid_seq')`).Scan(&versions, &next); err != nil {
		t.Fatal(err)
	}
	if versions != int64(len(want)) || next != 10 {
		t.Fatalf("carried versions = %d, next sid = %d, want %d and 10", versions, next, len(want))
	}
}
