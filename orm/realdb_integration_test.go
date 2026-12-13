package orm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/exg/calendarsync"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/jackc/pgx/v5"
)

// The TestRealDB* tests run the production schema setup (OpenStorage + EnsureSchema) and the instrument master,
// alias and calendar stores against real servers:
//
//	BANBOT_TEST_INTEGRATION=1 \
//	BANBOT_TEST_QDB_URL='postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable' \
//	BANBOT_TEST_PG_URL='postgres://postgres@127.0.0.1:5432/bantest?sslmode=disable' \
//	go test -count=1 -run TestRealDB ./orm/
//
// BANBOT_TEST_PG_URL must name a TimescaleDB database (the base schema creates hypertables). The tests create
// the banbot schema in the database when it is missing, write rows under a scope/source/calendar id unique to
// the run and never drop or truncate a production table, so they can share a database and be repeated.

const (
	realDBQuestEnv = "BANBOT_TEST_QDB_URL"
	realDBPgEnv    = "BANBOT_TEST_PG_URL"
)

// realDBDataDir is the data directory of the test storages: the storage identity, the QuestDB sid lease and the
// metadata version highwater derive from it, so every test process sharing a TMPDIR coordinates through it.
func realDBDataDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(os.TempDir(), "banbot-realdb")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	return dir
}

// realDBOpen opens the server named by env through the production path and makes sure its schema is current.
func realDBOpen(t *testing.T, env, dbType string) (*Storage, string) {
	t.Helper()
	testutil.RequireIntegration(t)
	url := os.Getenv(env)
	if url == "" {
		t.Skipf("set %s to run this test against a real %s", env, dbType)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dataDir := realDBDataDir(t)
	dbCfg := &config.DatabaseConfig{Url: url, DbType: dbType, AutoCreate: true, MaxPoolSize: 30}
	storage, err := OpenStorage(ctx, dbCfg, dataDir)
	if err != nil {
		t.Fatalf("open %s: %v", dbType, err)
	}
	t.Cleanup(storage.Close)
	if storage.IsQuestDB() != (dbType == "questdb") {
		t.Fatalf("storage backend questdb=%v, want %s", storage.IsQuestDB(), dbType)
	}
	if err := storage.EnsureSchema(ctx, dbCfg); err != nil {
		t.Fatalf("ensure %s schema: %v", dbType, err)
	}
	return storage, dataDir
}

func realDBRunID() string {
	return strconv.FormatInt(time.Now().UnixNano(), 36)
}

// realDBLatestVersion is the highest numeric version marker of a migration file.
func realDBLatestVersion(ddl string) int64 {
	var latest int64
	for _, section := range strings.Split(ddl, "-- version") {
		head, _, _ := strings.Cut(strings.TrimSpace(section), "\n")
		if v, err := strconv.ParseInt(strings.TrimSpace(head), 10, 64); err == nil && v > latest {
			latest = v
		}
	}
	return latest
}

func realDBQuestTables(t *testing.T, storage *Storage) map[string][2]bool {
	t.Helper()
	rows, err := storage.Pool().Query(context.Background(), `SELECT table_name, walEnabled, dedup FROM tables()`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := make(map[string][2]bool)
	for rows.Next() {
		var name string
		var wal, dedup bool
		if err := rows.Scan(&name, &wal, &dedup); err != nil {
			t.Fatal(err)
		}
		out[name] = [2]bool{wal, dedup}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRealDBQuestSchema(t *testing.T) {
	storage, _ := realDBOpen(t, realDBQuestEnv, "questdb")
	ctx := context.Background()
	tables := realDBQuestTables(t, storage)
	for _, name := range []string{instrumentTableQ, "symbol_alias_q", calendarDayTableQuest, calendarCovTableQuest} {
		state, ok := tables[name]
		if !ok || !state[0] || !state[1] {
			t.Fatalf("%s: exists=%v wal/dedup=%v, want a WAL table with DEDUP UPSERT KEYS", name, ok, state)
		}
	}
	if _, ok := tables["calendars_q"]; ok {
		t.Fatal("calendars_q survived migration version 7")
	}
	// the migrations ran on the server, not only in a fake
	var version *int64
	want := realDBLatestVersion(ddlQdbMigrations)
	deadline := time.Now().Add(storage.visibility().Read().Timeout)
	for {
		if err := storage.Pool().QueryRow(ctx, `SELECT max(version) FROM schema_migrations`).Scan(&version); err != nil {
			t.Fatal(err)
		}
		if (version != nil && *version >= want) || time.Now().After(deadline) {
			break
		}
		time.Sleep(storage.visibility().Read().Interval)
	}
	if version == nil || *version != want {
		t.Fatalf("schema_migrations version = %v, want %d", version, want)
	}
	// a second start finds nothing to do and leaves the schema alone
	if err := storage.runQdbMigrations(ctx); err != nil {
		t.Fatalf("second migration run: %v", err)
	}
	var count int64
	if err := storage.Pool().QueryRow(ctx, `SELECT count() FROM schema_migrations WHERE version = $1`, want).Scan(&count); err != nil || count != 1 {
		t.Fatalf("version %d recorded %d times (err=%v), want once", want, count, err)
	}
}

func TestRealDBTimescaleSchema(t *testing.T) {
	storage, _ := realDBOpen(t, realDBPgEnv, "timescale")
	ctx := context.Background()
	pool := storage.Pool()
	var ext string
	if err := pool.QueryRow(ctx, `SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'`).Scan(&ext); err != nil {
		t.Fatalf("timescaledb extension is not installed in the test database: %v", err)
	}
	for _, name := range []string{"instrument", "instrument_ver", "symbol_alias", "calendar_day", "calendar_cov"} {
		var found *string
		if err := pool.QueryRow(ctx, `SELECT to_regclass('public.' || $1)::text`, name).Scan(&found); err != nil || found == nil {
			t.Fatalf("table %s is missing after the migrations (err=%v)", name, err)
		}
	}
	var legacy *string
	if err := pool.QueryRow(ctx, `SELECT to_regclass('public.calendars')::text`).Scan(&legacy); err != nil || legacy != nil {
		t.Fatalf("calendars survived the migrations: %v err=%v", legacy, err)
	}
	rows, err := pool.Query(ctx, `SELECT hypertable_name::text FROM timescaledb_information.hypertables WHERE hypertable_schema = 'public' ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	hypertables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(hypertables) == 0 {
		t.Fatalf("no hypertable in the base schema: %v err=%v", hypertables, err)
	}
	t.Logf("timescaledb %s hypertables: %v", ext, hypertables)
	var version int64
	want := realDBLatestVersion(ddlPgMigrations)
	if err := pool.QueryRow(ctx, `SELECT max(version) FROM schema_migrations`).Scan(&version); err != nil || version != want {
		t.Fatalf("schema_migrations version = %d err=%v, want %d", version, err, want)
	}
	if err := runPgMigrations(ctx, pool); err != nil {
		t.Fatalf("second migration run: %v", err)
	}
}

// TestRealDBQuestBoundBooleans writes bound booleans through the production pool. QuestDB reads the "t" pgx
// sends for true in text format as false, so without questBoolCodec every bound true is stored as false.
func TestRealDBQuestBoundBooleans(t *testing.T) {
	storage, _ := realDBOpen(t, realDBQuestEnv, "questdb")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool := storage.Pool()
	table := quoteIdent("rdb" + realDBRunID() + "_bool")
	if _, err := pool.Exec(ctx, `CREATE TABLE `+table+` (ts TIMESTAMP, id INT, a BOOLEAN, b BOOLEAN) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), `DROP TABLE IF EXISTS `+table); err != nil {
			t.Errorf("drop %s: %v", table, err)
		}
	})
	yes := true
	var null *bool
	if _, err := pool.Exec(ctx, `INSERT INTO `+table+` (ts, id, a, b) VALUES ($1, 1, $2, $3), ($1, 2, $4, $5)`,
		time.Now().UTC(), true, false, &yes, null); err != nil {
		t.Fatal(err)
	}
	var a1, b1, a2, b2 bool
	if err := pool.QueryRow(ctx, `SELECT a, b FROM `+table+` WHERE id = 1`).Scan(&a1, &b1); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT a, b FROM `+table+` WHERE id = 2`).Scan(&a2, &b2); err != nil {
		t.Fatal(err)
	}
	if !a1 || b1 || !a2 || b2 {
		t.Fatalf("stored booleans = (%v,%v) (%v,%v), want (true,false) (true,false)", a1, b1, a2, b2)
	}
	var n int64
	if err := pool.QueryRow(ctx, `SELECT count() FROM `+table+` WHERE a = $1`, true).Scan(&n); err != nil || n != 2 {
		t.Fatalf("rows matching a bound true = %d err=%v, want 2", n, err)
	}
}

func TestRealDBQuestInstrumentRoundTrip(t *testing.T) {
	storage, dataDir := realDBOpen(t, realDBQuestEnv, "questdb")
	realDBInstrumentRoundTrip(t, storage, dataDir)
}

func TestRealDBTimescaleInstrumentRoundTrip(t *testing.T) {
	storage, dataDir := realDBOpen(t, realDBPgEnv, "timescale")
	realDBInstrumentRoundTrip(t, storage, dataDir)
}

// realDBInstrumentRoundTrip stores the instrument fixtures of every asset class through the path a runtime uses
// (a storage-bound catalog with a recovery directory), then reads them back with catalogs that have seen nothing.
func realDBInstrumentRoundTrip(t *testing.T, storage *Storage, dataDir string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	run := realDBRunID()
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
		return c, pq.WithCatalog(c)
	}

	var adds, wants []*Instrument
	seen := make(map[string]bool)
	for _, fx := range instrumentFixtures() {
		ins, err := NewInstrument(fx.venue, fx.info, fx.market)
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
	if err := c.EnsureInstruments(adds); err != nil {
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
	if err := freshQ.LoadVenue(scope); err != nil {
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
	listed, err := cq.Queries.ListInstruments(ctx, scope)
	if err != nil || len(listed) != len(wants) {
		t.Fatalf("ListInstruments = %d rows err=%v, want %d", len(listed), err, len(wants))
	}
	scopes, err := cq.Queries.ListScopes(ctx)
	if err != nil || !slices.Contains(scopes, scope) {
		t.Fatalf("ListScopes misses %s: err=%v", scope, err)
	}
	// ensuring a stored identity again returns its sid and writes nothing
	again := []*Instrument{{Scope: scope, Symbol: wants[0].Symbol}}
	if err := fresh.EnsureInstruments(again); err != nil || again[0].ID != c.Get(scope, wants[0].Symbol).ID {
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
	history, err := cq.Queries.ListInstrumentVersions(ctx, first.ID)
	if err != nil || len(history) != 2 || history[0].Ver != first.Ver || history[1].Ver <= first.Ver ||
		history[0].ListMs != first.ListMs || history[1].ListMs != 345600000 {
		t.Fatalf("versions = %+v err=%v", history, err)
	}
	if at, err := cq.Queries.GetInstrumentAt(ctx, first.ID, first.Ver/1000); err != nil || at == nil || at.ListMs != first.ListMs {
		t.Fatalf("version at the insert = %+v err=%v", at, err)
	}
	if at, err := cq.Queries.GetInstrumentAt(ctx, first.ID, history[1].Ver/1000+1); err != nil || at == nil || at.ListMs != 345600000 {
		t.Fatalf("version at the update = %+v err=%v", at, err)
	}
	if got := c.BySID(first.ID); got == nil || got.Ver != history[1].Ver || got.ListMs != 345600000 {
		t.Fatalf("catalog was not published the new version: %+v", got)
	}

	// aliases
	a, b := c.Get(scope, wants[0].Symbol), c.Get(scope, wants[1].Symbol)
	aliases := []*SymbolAlias{
		{Sid: a.ID, Source: source, RawID: "A1"},
		{Sid: a.ID, Source: source, RawID: "A2", StartMs: 1000, EndMs: 9000},
		{Sid: b.ID, Source: source, RawID: "B1"},
	}
	for range 2 { // the second save finds nothing to write
		if err := cq.SaveAliases(ctx, aliases); err != nil {
			t.Fatalf("SaveAliases: %v", err)
		}
	}
	stored, err := cq.Queries.ListAliases(ctx, source)
	if err != nil || !reflect.DeepEqual(stored, aliases) {
		t.Fatalf("stored aliases = %+v err=%v", stored, err)
	}
	moved := &SymbolAlias{Sid: a.ID, Source: source, RawID: "A2", StartMs: 1000}
	if err := cq.SaveAliases(ctx, []*SymbolAlias{moved}); err != nil {
		t.Fatal(err)
	}
	if stored, err = cq.Queries.ListAliases(ctx, source); err != nil || !reflect.DeepEqual(stored, []*SymbolAlias{aliases[0], moved, aliases[2]}) {
		t.Fatalf("aliases after the upsert = %+v err=%v", stored, err)
	}
	// a venue sees the instruments it has an alias for, whatever their scope
	venue, venueQ := newCatalog(source)
	if err := venueQ.LoadVenue(source); err != nil {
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
	if stored, err = cq.Queries.ListAliases(ctx, source); err != nil || !reflect.DeepEqual(stored, []*SymbolAlias{aliases[0], moved}) {
		t.Fatalf("aliases after the delete = %+v err=%v", stored, err)
	}

	// a deleted instrument leaves the live master and keeps its history
	last := c.Get(scope, wants[len(wants)-1].Symbol)
	if err := cq.DelInstrument(ctx, last.ID); err != nil {
		t.Fatalf("DelInstrument: %v", err)
	}
	if listed, err = cq.Queries.ListInstruments(ctx, scope); err != nil || len(listed) != len(wants)-1 ||
		slices.ContainsFunc(listed, func(i *Instrument) bool { return i.ID == last.ID }) {
		t.Fatalf("ListInstruments after the delete = %d rows err=%v", len(listed), err)
	}
	if at, err := cq.Queries.GetInstrumentAt(ctx, last.ID, last.Ver/1000); err != nil || at == nil || at.Symbol != last.Symbol {
		t.Fatalf("history of the deleted instrument = %+v err=%v", at, err)
	}
}

func TestRealDBQuestCalendarRoundTrip(t *testing.T) {
	storage, _ := realDBOpen(t, realDBQuestEnv, "questdb")
	realDBCalendarRoundTrip(t, storage)
}

func TestRealDBTimescaleCalendarRoundTrip(t *testing.T) {
	storage, _ := realDBOpen(t, realDBPgEnv, "timescale")
	realDBCalendarRoundTrip(t, storage)
}

func realDBCalendarRoundTrip(t *testing.T, storage *Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	store := NewCalendarStore(storage)
	id := "RDB" + strings.ToUpper(realDBRunID())
	if cov, err := store.GetCalendarCoverage(ctx, id); err != nil || cov != nil {
		t.Fatalf("coverage of an unknown calendar = %+v err=%v", cov, err)
	}
	first := calendarTestUpdate(20240101, 20240105, 20240102, 20240103, 20240104, 20240105)
	first.ID = id
	cov, err := store.SaveCalendar(ctx, first)
	if err != nil {
		t.Fatalf("SaveCalendar: %v", err)
	}
	if cov.ID != id || cov.From != 20240101 || cov.To != 20240105 || cov.TZ != first.TZ || cov.UpdatedMS == 0 {
		t.Fatalf("coverage = %+v", cov)
	}
	again, err := store.SaveCalendar(ctx, first)
	if err != nil || again.UpdatedMS != cov.UpdatedMS {
		t.Fatalf("repeated save rewrote the calendar: %+v then %+v err=%v", cov, again, err)
	}
	days, err := store.GetCalendarDays(ctx, id, 20240101, 20240131)
	if err != nil || len(days) != 4 {
		t.Fatalf("days = %+v err=%v", days, err)
	}
	for i, day := range days {
		if want := first.Days[i]; !reflect.DeepEqual(day, want) {
			t.Fatalf("day %d changed in the database\n got  %+v\n want %+v", i, day, want)
		}
	}
	// a correction removes a day and extends the range
	fixed := calendarTestUpdate(20240101, 20240107, 20240102, 20240104, 20240105)
	fixed.ID = id
	if _, err := store.SaveCalendar(ctx, fixed); err != nil {
		t.Fatalf("SaveCalendar (correction): %v", err)
	}
	cal, loaded, err := store.LoadCalendar(ctx, id)
	if err != nil || cal == nil || loaded.From != 20240101 || loaded.To != 20240107 {
		t.Fatalf("loaded = %+v err=%v", loaded, err)
	}
	if _, ok := cal.Day(20240103); ok {
		t.Fatal("removed day is still read")
	}
	if got := cal.Days(20240101, 20240107); len(got) != 3 {
		t.Fatalf("days after the correction = %+v", got)
	}
	list, err := store.ListCalendarCoverage(ctx)
	if err != nil || !slices.ContainsFunc(list, func(c *calendarsync.CalendarCoverage) bool { return c.ID == id && c.To == 20240107 }) {
		t.Fatalf("list misses %s: err=%v", id, err)
	}
}

// TestRealDBQuestLegacyCatalogCarryOver runs the statements of migration version 6 that carry exsymbol_q over,
// on copies of the three tables named for this run, with rows of every legacy market type.
func TestRealDBQuestLegacyCatalogCarryOver(t *testing.T) {
	storage, _ := realDBOpen(t, realDBQuestEnv, "questdb")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	pool := storage.Pool()
	prefix := "rdb" + realDBRunID() + "_"
	names := []string{"exsymbol_q", instrumentTableQ, "symbol_alias_q"}
	rename := func(sql string) string {
		for _, name := range names {
			sql = strings.ReplaceAll(sql, name, prefix+name)
		}
		return sql
	}
	t.Cleanup(func() {
		for _, name := range names {
			if _, err := pool.Exec(context.Background(), `DROP TABLE IF EXISTS `+quoteIdent(prefix+name)); err != nil {
				t.Errorf("drop %s: %v", prefix+name, err)
			}
		}
	})
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%v\n%s", err, sql)
		}
	}
	waitApplied := func(table string) {
		t.Helper()
		deadline := time.Now().Add(storage.visibility().Read().Timeout)
		for {
			_, applied, suspended, err := queryCompactWalFallback(ctx, pool, table)
			if err != nil || suspended {
				t.Fatalf("WAL of %s: suspended=%v err=%v", table, suspended, err)
			}
			if applied {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("WAL of %s was not applied within %s", table, storage.visibility().Read().Timeout)
			}
			time.Sleep(storage.visibility().Read().Interval)
		}
	}

	// the legacy table as versions 3 and 4 left it
	var legacyDDL, section6 string
	for _, section := range strings.Split(ddlQdbMigrations, "-- version") {
		head, body, _ := strings.Cut(strings.TrimSpace(section), "\n")
		switch strings.TrimSpace(head) {
		case "3":
			for _, stmt := range splitQuestDBStatements(body) {
				if strings.HasPrefix(stmt, "CREATE TABLE IF NOT EXISTS exsymbol_q") {
					legacyDDL = stmt
				}
			}
		case "6":
			section6 = body
		}
	}
	if legacyDDL == "" || section6 == "" {
		t.Fatal("migration file has no exsymbol_q table or no version 6")
	}
	exec(rename(legacyDDL))
	exec(rename(`ALTER TABLE exsymbol_q ADD COLUMN agg_rules STRING`))
	base := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	type legacyRow struct {
		sid                               int32
		ts                                time.Time
		exchange, exgReal, market, symbol string
		combined                          bool
		listMs, delistMs                  int64
		deleted                           bool
		aggRules                          string
	}
	legacy := []legacyRow{
		{1, base, "binance", "", "spot", "BTC/USDT", false, 1000, 0, false, ""},
		{2, base, "binance", "", "linear", "BTC/USDT:USDT", false, 2000, 0, false, ""},
		{2, base.Add(time.Second), "binance", "", "linear", "BTC/USDT:USDT", false, 2000, 9000, false, `{"x":1}`},
		{3, base, "binance", "", "inverse", "BTC/USD:BTC", false, 0, 0, false, ""},
		{4, base, "binance", "", "option", "BTC/USDT:USDT-240329-60000-C", false, 0, 0, false, ""},
		{5, base, "china", "XSHG", "spot", "600000", true, 0, 0, false, ""},
		{6, base, "binance", "", "spot", "GONE/USDT", false, 0, 0, false, ""},
		{6, base.Add(time.Second), "binance", "", "spot", "GONE/USDT", false, 0, 0, true, ""},
	}
	for _, r := range legacy {
		var exgReal any // old writers left exg_real NULL when it equalled the exchange
		if r.exgReal != "" {
			exgReal = r.exgReal
		}
		exec(rename(`INSERT INTO exsymbol_q (sid, ts, exchange, exg_real, market, symbol, combined, list_ms, delist_ms, is_deleted, agg_rules)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`), r.sid, r.ts, r.exchange, exgReal, r.market, r.symbol, r.combined, r.listMs, r.delistMs, r.deleted, r.aggRules)
	}
	waitApplied(prefix + "exsymbol_q")
	var visible int64
	if err := pool.QueryRow(ctx, `SELECT count() FROM `+quoteIdent(prefix+"exsymbol_q")).Scan(&visible); err != nil || visible != int64(len(legacy)) {
		t.Fatalf("legacy rows visible = %d err=%v, want %d", visible, err, len(legacy))
	}

	for _, stmt := range splitQuestDBStatements(section6) {
		exec(rename(stmt))
	}
	waitApplied(prefix + instrumentTableQ)
	waitApplied(prefix + "symbol_alias_q")

	type carried struct {
		Sid               int32
		Symbol, Scope     string
		Asset, Kind       string
		Inverse, Combined bool
		ListMs, DelistMs  int64
		AggRules          *string
		Deleted           bool
	}
	rows, err := pool.Query(ctx, fmt.Sprintf(`SELECT sid, symbol, scope, asset, kind, inverse, combined, list_ms, delist_ms, agg_rules,
coalesce(is_deleted, false) FROM (SELECT * FROM %s LATEST BY sid) ORDER BY sid`, quoteIdent(prefix+instrumentTableQ)))
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (carried, error) {
		var c carried
		err := row.Scan(&c.Sid, &c.Symbol, &c.Scope, &c.Asset, &c.Kind, &c.Inverse, &c.Combined, &c.ListMs, &c.DelistMs, &c.AggRules, &c.Deleted)
		return c, err
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range got { // an empty and a NULL agg_rules are the same fact
		if got[i].AggRules != nil && *got[i].AggRules == "" {
			got[i].AggRules = nil
		}
	}
	agg := `{"x":1}`
	want := []carried{
		{1, "BTC/USDT", "binance", "crypto", KindSpot, false, false, 1000, 0, nil, false},
		{2, "BTC/USDT:USDT", "binance", "crypto", KindPerp, false, false, 2000, 9000, &agg, false},
		{3, "BTC/USD:BTC", "binance", "crypto", KindPerp, true, false, 0, 0, nil, false},
		{4, "BTC/USDT:USDT-240329-60000-C", "binance", "crypto", KindOption, false, false, 0, 0, nil, false},
		{5, "600000", "XSHG", "crypto", KindSpot, false, true, 0, 0, nil, false},
		{6, "GONE/USDT", "binance", "crypto", KindSpot, false, false, 0, 0, nil, true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("carried instruments\n got  %+v\n want %+v", got, want)
	}
	var versions int64
	if err := pool.QueryRow(ctx, `SELECT count() FROM `+quoteIdent(prefix+instrumentTableQ)).Scan(&versions); err != nil || versions != int64(len(legacy)) {
		t.Fatalf("carried versions = %d err=%v, want every legacy version (%d)", versions, err, len(legacy))
	}
	// one alias per live legacy symbol, under the venue it was stored for
	rows, err = pool.Query(ctx, fmt.Sprintf(`SELECT sid, source, raw_id, start_ms, end_ms FROM %s ORDER BY sid`, quoteIdent(prefix+"symbol_alias_q")))
	if err != nil {
		t.Fatal(err)
	}
	gotAliases, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (SymbolAlias, error) {
		var a SymbolAlias
		var end *int64
		err := row.Scan(&a.Sid, &a.Source, &a.RawID, &a.StartMs, &end)
		if end != nil {
			a.EndMs = *end
		}
		return a, err
	})
	wantAliases := []SymbolAlias{
		{Sid: 1, Source: "binance", RawID: "BTC/USDT"},
		{Sid: 2, Source: "binance", RawID: "BTC/USDT:USDT"},
		{Sid: 3, Source: "binance", RawID: "BTC/USD:BTC"},
		{Sid: 4, Source: "binance", RawID: "BTC/USDT:USDT-240329-60000-C"},
		{Sid: 5, Source: "china", RawID: "600000"},
	}
	if err != nil || !reflect.DeepEqual(gotAliases, wantAliases) {
		t.Fatalf("carried aliases\n got  %+v\n want %+v\n err=%v", gotAliases, wantAliases, err)
	}
}

// TestRealDBTimescaleLegacyCatalogCarryOver runs the migration section that creates the instrument master on a
// legacy exsymbol table with rows of every market type, in a schema of its own inside a rolled-back transaction.
func TestRealDBTimescaleLegacyCatalogCarryOver(t *testing.T) {
	storage, _ := realDBOpen(t, realDBPgEnv, "timescale")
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
	schema := "rdb" + realDBRunID()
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
	for _, section := range strings.Split(ddlPgMigrations, "-- version") {
		if _, rest, ok := strings.Cut(section, "\n"); ok && strings.Contains(rest, "CREATE TABLE IF NOT EXISTS public.instrument") {
			body = rest
		}
	}
	if body == "" {
		t.Fatal("no migration section creates the instrument master")
	}
	exec(strings.ReplaceAll(body, "public.", ""))

	q := NewWithStorage(&SubQueries{db: tx, storage: storage}, storage)
	type carried struct {
		Sid               int32
		Symbol, Scope     string
		Asset, Kind       string
		Inverse, Combined bool
		ListMs, DelistMs  int64
		AggRules          string
	}
	want := []carried{
		{1, "BTC/USDT", "binance", "crypto", KindSpot, false, false, 1000, 0, ""},
		{2, "BTC/USDT:USDT", "binance", "crypto", KindPerp, false, false, 2000, 9000, `{"x":1}`},
		{3, "BTC/USD:BTC", "binance", "crypto", KindPerp, true, false, 0, 0, ""},
		{4, "BTC/USDT:USDT-240329-60000-C", "binance", "crypto", KindOption, false, false, 0, 0, ""},
		{9, "600000", "XSHG", "crypto", KindSpot, false, true, 0, 0, ""},
	}
	var got []carried
	for _, scope := range []string{"binance", "XSHG"} {
		// read with the production reader: the carried rows must scan into Instrument
		list, err := q.ListInstruments(ctx, scope)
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
	aliases, err := q.ListAliases(ctx, "")
	if err != nil || len(aliases) != len(want) {
		t.Fatalf("carried aliases = %+v err=%v", aliases, err)
	}
	if china, err := q.ListAliases(ctx, "china"); err != nil || len(china) != 1 || china[0].Sid != 9 || china[0].RawID != "600000" {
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
