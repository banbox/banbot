package entry

// End-to-end back-test harness on real databases (TimescaleDB and QuestDB), driven through the production CLI
// entry (runExplicitBackTest): config text -> `markets` -> venue sessions (the real banexg adapters, offline: NetDisable
// plus `venues.<id>.market_snapshot`) -> instrument master and calendars read from the database -> bars read from
// the database -> feeder -> strategy -> order manager -> ledger -> report files in OutPath.
//
// Nothing is mocked below the entry: the seeding uses the production writers (ormCatalog.Catalog.SyncVenue for the
// instrument master, calendarstore.CalendarStore for calendars, Queries.InsertSeries for bars, Queries.SaveAdjFactors,
// Queries.SaveCorpActions ...) and, on QuestDB, waits until the written rows are visible before the run
// (AGENTS.md: a WAL table is write-then-read-async).
//
// Switch and URLs (same as the other real-DB tests):
//
//	BANBOT_TEST_INTEGRATION=1
//	BANBOT_TEST_PG_URL='postgres://postgres@127.0.0.1:55432/bantest?sslmode=disable'          (TimescaleDB)
//	BANBOT_TEST_QDB_URL='postgresql://admin:quest@127.0.0.1:58812/qdb?sslmode=disable'         (QuestDB)
//
// A backend whose URL is unset is skipped; the cross-backend identity check runs when both are set (inside the
// same test function: e2eRun executes the scenario once per backend and compares the normalized results).
// Nothing is wiped. Repeated and concurrent runs on the shared servers are isolated by e2eIsolate: a private
// database per run on TimescaleDB, the integration lock on QuestDB (see there). The QuestDB data dir is shared with
// the orm real-DB tests ($TMPDIR/banbot-realdb): the sid coordination files derive from it.
//
// Usage of the harness (a scenario is a function from *e2eEnv to the config text and the checks):
//
//	func TestE2EMyScenario(t *testing.T) {
//	    e2eRun(t, "my_scenario", func(env *e2eEnv) *e2eSetup {
//	        // 1. venues: env.Venue("binance", banexg.MarketLinear, markets...) writes the market snapshot
//	        //    (`venues.<id>.market_snapshot`) and returns the offline venue session the master is seeded from
//	        // 2. instruments: env.Seed(venue) writes the instrument master (production SyncVenue) and returns the
//	        //    stored instruments by symbol
//	        // 3. bars: env.InsertBars(ins, "15m", rows) / env.InsertSeries(...) writes through InsertSeries and
//	        //    waits for visibility
//	        // 4. return the setup: Config (yaml fragment merged into the base config), Script (strategy hook),
//	        //    Checks (assertions on the *e2eResult of ONE backend)
//	    })
//	}
//
// e2eResult carries the parsed detail.json (Detail), the orders (Orders, from orders.gob), the raw output dir and a
// normalized text dump (Dump) in which run-specific values (the run tag in symbols, sids, output paths,
// wall-clock times) are removed; the dumps of both backends must be identical.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/banbox/banbot/strat/examples" // built-in strategies the e2e scenarios run

	"github.com/banbox/banbot/orm/schemas"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/exg/calendarsync"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/internal/testenv"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/calendarstore"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"gopkg.in/yaml.v3"
)

const (
	e2eEnvPG  = "BANBOT_TEST_PG_URL"
	e2eEnvQDB = "BANBOT_TEST_QDB_URL"
)

// e2eBackend is one database server the scenarios run on.
type e2eBackend struct {
	Name   string // "timescale" | "questdb"
	URL    string
	DBType string
}

// e2eBackends lists the configured backends (skips the test when none is configured).
func e2eBackends(t *testing.T) []e2eBackend {
	t.Helper()
	testutil.RequireIntegration(t)
	var out []e2eBackend
	if url := os.Getenv(e2eEnvPG); url != "" {
		out = append(out, e2eBackend{Name: "timescale", URL: url, DBType: "timescale"})
	}
	if url := os.Getenv(e2eEnvQDB); url != "" {
		out = append(out, e2eBackend{Name: "questdb", URL: url, DBType: "questdb"})
	}
	if len(out) == 0 {
		t.Skipf("set %s and/or %s to run the end-to-end back-tests on a real database", e2eEnvPG, e2eEnvQDB)
	}
	return out
}

// e2eDataDir is the data dir shared by the real-DB tests of the process ($TMPDIR/banbot-realdb).
func e2eDataDir(t *testing.T) string {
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

// e2eIsolate gives one test run its own corner of the backend so that concurrent `go test` processes on one
// server cannot interfere (a purge of "every pair of the market", the per-sid insert-job marker that makes a second
// writer of the same sid/timeframe store nothing, instruments seeded under fixed symbols):
//
//   - TimescaleDB: a private database (CREATE DATABASE banbot_e2e_<tag>) and a private data dir, both removed when
//     the test ends. The database is only dropped by the test that created it.
//   - QuestDB has no databases or schemas: the test takes the integration lock (testenv.LockRealDB, the one the orm
//     test binaries hold) until it ends, so no other test process writes the same tables meanwhile. The data dir
//     stays shared: the QuestDB sid coordination files derive from it.
//
// It returns the backend to use (the URL of the private database) and the data dir.
func e2eIsolate(t *testing.T, b e2eBackend, tag string) (e2eBackend, string) {
	t.Helper()
	shared := e2eDataDir(t)
	if b.DBType != "timescale" {
		unlock := testenv.LockRealDB()
		t.Cleanup(unlock)
		return b, shared
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, b.URL)
	if err != nil {
		t.Fatalf("connect %s: %v", e2eEnvPG, err)
	}
	name := "banbot_e2e_" + strings.ToLower(tag)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("create private database: %v", err)
	}
	u, err := url.Parse(b.URL)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	dir := filepath.Join(shared, "run-"+name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { // runs after the storage and pool of the test are closed
		_ = os.RemoveAll(dir)
		if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Logf("drop private database %s: %v", name, err)
		}
		_ = admin.Close(ctx)
	})
	b.URL = u.String()
	return b, dir
}

// e2eEnv is the seeding side of one scenario run on one backend.
type e2eEnv struct {
	T       *testing.T
	Backend e2eBackend
	Tag     string // run tag: unique per test run, part of every seeded symbol ("E2" + base36 time)
	DataDir string
	Ctx     context.Context
	Storage *ormStorage.Storage
	Catalog *ormCatalog.Catalog
	DB      *config.DatabaseConfig

	venues    map[string]*e2eVenue // by venue id
	snapshots map[string]map[string]any
	// Sym maps a stable scenario name ("BTC") to the run-unique base ("BTC" + Tag suffix is NOT used: see Base).
}

// e2eVenue is a venue session of the seeding side: the real adapter, offline.
type e2eVenue struct {
	ID       string
	Type     string
	Exchange banexg.Venue
	Markets  banexg.MarketMap
}

// Venue registers the markets of one venue (symbol -> market, the run tag is applied to every symbol by the caller
// through Sym) as the venue's market snapshot and creates the offline venue session of the seeding side. One
// venue id carries ONE market type per run (the snapshot is per venue id).
func (e *e2eEnv) Venue(id, marketType string, markets ...*banexg.Market) *e2eVenue {
	e.T.Helper()
	if e.venues[id] != nil {
		e.T.Fatalf("venue %s already registered", id)
	}
	table := banexg.MarketMap{}
	for _, m := range markets {
		table[m.Symbol] = m
	}
	snap := map[string]any{"exchange": id, "market_type": marketType, "markets": table}
	raw, err := json.MarshalIndent(snap, "", " ")
	if err != nil {
		e.T.Fatal(err)
	}
	rel := filepath.Join("e2e", e.Tag, e.Backend.Name, id+".json")
	path := filepath.Join(e.DataDir, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		e.T.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		e.T.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	e.snapshots[id] = map[string]any{"market_snapshot": "@" + filepath.ToSlash(rel), "market_snapshot_sha256": hex.EncodeToString(sum[:])}
	venue, verr := newOfflineVenue(id, marketType)
	if verr != nil {
		e.T.Fatal(verr)
	}
	v := &e2eVenue{ID: id, Type: marketType, Exchange: venue, Markets: table}
	e.venues[id] = v
	return v
}

// newOfflineVenue creates the real adapter with the options exgmarket.NewMarkets would give it, network disabled.
func newOfflineVenue(id, marketType string) (banexg.Venue, *errs.Error) {
	cfg := &config.Config{Markets: map[string]*config.MarketConfig{"m": {Data: id, Type: marketType, Profile: "crypto"}}}
	markets, err := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{NetDisable: true})
	if err != nil {
		return nil, err
	}
	return markets.List()[0].DataExchange(), nil
}

// Seed writes the instrument master of a venue (the production Catalog.SyncVenue) and returns the stored
// instruments by symbol.
func (e *e2eEnv) Seed(v *e2eVenue) map[string]*orm.Instrument {
	e.T.Helper()
	if _, err := e.Catalog.SyncVenue(e.Ctx, v.Exchange, ormCatalog.SyncOptions{Markets: v.Markets}); err != nil {
		e.T.Fatalf("seed %s instruments: %v", v.ID, err)
	}
	out := map[string]*orm.Instrument{}
	for symbol := range v.Markets {
		ins := e.Catalog.ByAlias(v.ID, symbol)
		if ins == nil {
			e.T.Fatalf("seeded instrument %s not found", symbol)
		}
		out[symbol] = ins
	}
	return out
}

// SeedCalendar stores the trading days of the calendar a market belongs to (the id calendarsync.CalendarRefOf derives) as a
// provider calendar through the production CalendarStore: the weekdays of the market's session templates between
// from and to (YYYYMMDD) minus holidays, early closes (date -> local minute) marking half days. It returns the
// calendar id. Seed the calendar before the instruments' bars: the bar labels follow it.
func (e *e2eEnv) SeedCalendar(v *e2eVenue, m *banexg.Market, from, to int32, holidays []int32, early map[int32]int) string {
	e.T.Helper()
	ref, err := calendarsync.CalendarRefOf(v.Exchange.Info(), m)
	if err != nil {
		e.T.Fatal(err)
	}
	if len(ref.Sessions) == 0 {
		e.T.Fatalf("market %s has no session templates", m.Symbol)
	}
	days, err := calendar.ExpandTemplates(calendar.TemplateSpec{Sessions: ref.Sessions, TZ: ref.TZ, From: from, To: to, Holidays: holidays, EarlyClose: early})
	if err != nil {
		e.T.Fatal(err)
	}
	up := &calendarsync.CalendarUpdate{ID: ref.ID, TZ: ref.TZ, Source: calendarsync.CalendarSourceProvider, Template: ref.Template, From: from, To: to, Days: days}
	if _, serr := calendarstore.NewCalendarStore(e.Storage).SaveCalendar(e.Ctx, up); serr != nil {
		e.T.Fatalf("save calendar %s: %v", ref.ID, serr)
	}
	return ref.ID
}

// SessionBars lists the labels of the bars of one timeframe of an instrument's calendar in [fromMS, toMS) and
// gives each its OHLC through price (labels outside the sessions never appear: holidays and nights have no bars).
func (e *e2eEnv) SessionBars(ins *orm.Instrument, tf string, fromMS, toMS int64, price func(labelMS int64) (o, h, l, c float64)) []e2eBar {
	e.T.Helper()
	cal := ins.Calendar()
	tfMS := int64(tfSecs(tf)) * 1000
	var bars []e2eBar
	for ms := cal.Bind(tfMS).First(fromMS); ms < toMS; ms = cal.Bind(tfMS).Next(ms) {
		o, h, l, c := price(ms)
		bars = append(bars, e2eBar{MS: ms, O: o, H: h, L: l, C: c})
	}
	return bars
}

// e2eBar is one seeded bar: label (start) time in ms and the OHLCV values; Extra are extension columns.
type e2eBar struct {
	MS         int64
	O, H, L, C float64
	V          float64
	Extra      map[string]any
}

// InsertBars writes closed bars of one timeframe through the production InsertSeries and waits until they are
// readable (QuestDB WAL).
func (e *e2eEnv) InsertBars(ins *orm.Instrument, tf string, bars []e2eBar) {
	e.T.Helper()
	e.insertBars(ins, tf, bars, false)
}

// InsertBarsAgg is InsertBars with the larger stored timeframes refreshed from the rows (the downloader's write).
func (e *e2eEnv) InsertBarsAgg(ins *orm.Instrument, tf string, bars []e2eBar) {
	e.T.Helper()
	e.insertBars(ins, tf, bars, true)
}

func (e *e2eEnv) insertBars(ins *orm.Instrument, tf string, bars []e2eBar, aggBig bool) {
	e.T.Helper()
	if len(bars) == 0 {
		return
	}
	tfMS := int64(tfSecs(tf)) * 1000
	rows := make([]*orm.DataSeries, 0, len(bars))
	for _, b := range bars {
		vol := b.V
		if vol == 0 {
			vol = 1_000_000
		}
		kl := &banexg.Kline{Time: b.MS, Open: b.O, High: b.H, Low: b.L, Close: b.C, Volume: vol, Quote: b.C * vol}
		row := orm.NewDataSeriesFromKline(ins, tf, kl, nil, false, true)
		row.EndMS = ins.Calendar().Bind(tfMS).BarEnd(b.MS)
		for k, v := range b.Extra {
			row.Values[k] = v
		}
		rows = append(rows, row)
	}
	q, conn, err := e.Storage.Conn(e.Ctx)
	if err != nil {
		e.T.Fatal(err)
	}
	defer conn.Release()
	last := bars[len(bars)-1].MS
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, last+tfMS, e.Storage)
	options.Live = true
	sess := ormCatalog.On(q).WithSeriesCatalog(e.Catalog).WithKlineRuntimeOptions(options)
	if v := e.venueOf(ins); v != nil {
		sess = sess.WithExchange(v.Exchange)
	}
	n, ierr := series.On(sess).Insert(context.Background(), series.InsertRequest{TimeFrame: tf, Ins: ins, Rows: rows, AggBig: aggBig})
	if ierr != nil || n != int64(len(rows)) {
		e.T.Fatalf("insert %s %s bars: n=%d err=%v", ins.Symbol, tf, n, ierr)
	}
	e.waitBars(sess, ins, tf, bars[0].MS, last+tfMS, len(rows))
}

func (e *e2eEnv) venueOf(ins *orm.Instrument) *e2eVenue {
	for _, v := range e.venues {
		if _, ok := v.Markets[ins.Symbol]; ok {
			return v
		}
	}
	return nil
}

// waitBars polls until the stored bars of [from, to) number want (the WAL table is write-then-read-async).
func (e *e2eEnv) waitBars(q *ormStorage.Queries, ins *orm.Instrument, tf string, from, to int64, want int) {
	e.T.Helper()
	deadline := time.Now().Add(60 * time.Second)
	got := -1
	for {
		rows, err := series.On(q).Read(context.Background(), series.ReadRequest{Ins: ins, TimeFrame: tf, StartMS: from, EndMS: to, Limit: 0, WithUnfinished: false})
		if err == nil {
			got = len(rows)
			if got >= want {
				return
			}
		}
		if time.Now().After(deadline) {
			e.T.Fatalf("%s %s bars not visible: got %d want %d (err=%v)", ins.Symbol, tf, got, want, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Queries opens a query session bound to the seeding catalog.
func (e *e2eEnv) Queries() (*ormStorage.Queries, func()) {
	e.T.Helper()
	q, conn, err := e.Storage.Conn(e.Ctx)
	if err != nil {
		e.T.Fatal(err)
	}
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, time.Now().UnixMilli(), e.Storage)
	options.Live = true
	return ormCatalog.On(q).WithSeriesCatalog(e.Catalog).WithKlineRuntimeOptions(options), conn.Release
}

// QueriesOn is Queries bound to the venue's (offline) exchange adapter, as the writers that resolve calendars and
// bar schemas through the exchange need it (SyncRollTable ...).
func (e *e2eEnv) QueriesOn(v *e2eVenue) (*ormStorage.Queries, func()) {
	e.T.Helper()
	q, release := e.Queries()
	return q.WithExchange(v.Exchange), release
}

func tfSecs(tf string) int {
	switch tf {
	case "1m":
		return 60
	case "5m":
		return 300
	case "15m":
		return 900
	case "1h":
		return 3600
	case "1d":
		return 86400
	}
	panic("e2e: timeframe " + tf)
}

// e2eSetup is what a scenario returns: the config fragment and the strategy script of the run.
type e2eSetup struct {
	// Config is the yaml of the run (without `database`, `time_*` of the harness defaults unless overridden):
	// markets, run_policy, wallet_amounts, base_currency, fx_rates, accounts, bt_* ...
	Config string
	// Venues are the venue ids whose market snapshot options the harness adds to `venues:`.
	Venues []string
	// VenueOptions are extra options per venue id (fees ...), merged next to the snapshot options.
	VenueOptions map[string]map[string]any
	// NoSnapshot leaves `market_snapshot` out of `venues:`: the run resolves its instruments from the stored master.
	NoSnapshot bool
	TimeStart  string // "YYYYMMDD" or "YYYYMMDDHHMM"
	TimeEnd    string
	// Script is installed under the strategy name e2eScriptName for this run (run_policy name "e2e:script").
	Script *strat.TradeStrat
	// Options adjusts the run options (progress output, ...) before the run starts.
	Options func(o *RunOptions)
	// Checks asserts the result of ONE backend (called once per backend).
	Checks func(t *testing.T, res *e2eResult)
	// RawOut replaces the detail.json/orders.gob loading for runs that write other artifacts (a factor run): it
	// reads the output directory of ONE backend, asserts, and returns the normalized text the backends are compared
	// by.
	RawOut func(t *testing.T, outDir string) string
}

const e2eScriptName = "e2e:script"

var (
	e2eScriptOnce sync.Once
	e2eScriptMu   sync.Mutex
	e2eScriptCur  *strat.TradeStrat
)

func e2eInstallScript(s *strat.TradeStrat) {
	e2eScriptOnce.Do(func() {
		strat.RegisterStrategy(e2eScriptName, func(_ *config.RunPolicyConfig) *strat.TradeStrat {
			e2eScriptMu.Lock()
			defer e2eScriptMu.Unlock()
			cur := *e2eScriptCur
			return &cur
		})
	})
	e2eScriptMu.Lock()
	e2eScriptCur = s
	e2eScriptMu.Unlock()
}

// e2eResult is the outcome of one run on one backend.
type e2eResult struct {
	Backend string
	OutDir  string
	Detail  map[string]any
	Orders  []*ormo.InOutOrder
	Tag     string
	Dump    string // normalized text, identical across backends
}

// Num reads a numeric field of detail.json.
func (r *e2eResult) Num(key string) float64 {
	v, ok := r.Detail[key].(float64)
	if !ok {
		return math.NaN()
	}
	return v
}

// e2eRun runs the scenario on every configured backend and compares the normalized results.
func e2eRun(t *testing.T, name string, scenario func(env *e2eEnv) *e2eSetup) map[string]*e2eResult {
	t.Helper()
	backends := e2eBackends(t)
	tag := "E2" + strings.ToUpper(strconv.FormatInt(time.Now().UnixNano()/1000, 36))
	results := map[string]*e2eResult{}
	for _, b := range backends {
		b := b
		t.Run(b.Name, func(t *testing.T) {
			results[b.Name] = e2eRunOne(t, name, tag, b, scenario)
		})
	}
	if len(results) == 2 {
		a, b := results["timescale"], results["questdb"]
		if a == nil || b == nil {
			t.Fatalf("a backend run failed: cannot compare")
		}
		if a.Dump != b.Dump {
			t.Fatalf("results differ between the backends:\n%s", firstDiff(a.Dump, b.Dump))
		}
		t.Logf("timescale and questdb results are identical (%d bytes of normalized dump)", len(a.Dump))
	}
	return results
}

func firstDiff(a, b string) string {
	la, lb := strings.Split(a, "\n"), strings.Split(b, "\n")
	for i := 0; i < len(la) || i < len(lb); i++ {
		var x, y string
		if i < len(la) {
			x = la[i]
		}
		if i < len(lb) {
			y = lb[i]
		}
		if x != y {
			return fmt.Sprintf("line %d:\n timescale: %s\n questdb:   %s", i+1, x, y)
		}
	}
	return "(identical)"
}

func e2eRunOne(t *testing.T, name, tag string, b e2eBackend, scenario func(env *e2eEnv) *e2eSetup) *e2eResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	t.Cleanup(cancel)
	b, dir := e2eIsolate(t, b, tag)
	dbCfg := &config.DatabaseConfig{Url: b.URL, DbType: b.DBType, AutoCreate: true, Migrate: true, MaxPoolSize: 30}
	storage, err := ormStorage.OpenStorage(ctx, dbCfg, dir)
	if err != nil {
		t.Fatalf("open %s: %v", b.Name, err)
	}
	t.Cleanup(storage.Close)
	if err := storage.EnsureSchema(ctx, dbCfg, schemas.RefSteps()); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	env := &e2eEnv{T: t, Backend: b, Tag: tag, DataDir: dir, Ctx: ctx, Storage: storage, DB: dbCfg,
		Catalog:   ormCatalog.NewCatalogWithStorage(storage, ormCatalog.NewSIDAllocatorForStorage(storage.Identity(), dir), ""),
		venues:    map[string]*e2eVenue{},
		snapshots: map[string]map[string]any{}}
	if err := ormCatalog.BindExSymbolRecoveryDir(env.Catalog, dir); err != nil {
		t.Fatal(err)
	}
	setup := scenario(env)
	out := t.TempDir()
	cfgText := env.configText(setup)
	args := RunOptions{Process: Process{Load: config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: cfgText}, NetOff: true}, Out: out}
	if setup.Script != nil {
		e2eInstallScript(setup.Script)
	}
	if setup.Options != nil {
		setup.Options(&args)
	}
	if runErr := runExplicitBackTest(args); runErr != nil {
		t.Fatalf("runExplicitBackTest on %s: %v\nconfig:\n%s", b.Name, runErr, cfgText)
	}
	if setup.RawOut != nil {
		return &e2eResult{Backend: b.Name, OutDir: out, Tag: tag, Dump: setup.RawOut(t, out)}
	}
	res := e2eLoadResult(t, b.Name, tag, out)
	if setup.Checks != nil {
		setup.Checks(t, res)
	}
	return res
}

// configText assembles the yaml of the run.
func (e *e2eEnv) configText(s *e2eSetup) string {
	var root map[string]any
	if err := yaml.Unmarshal([]byte(s.Config), &root); err != nil {
		e.T.Fatalf("scenario config: %v", err)
	}
	if root == nil {
		root = map[string]any{}
	}
	root["database"] = map[string]any{"url": e.Backend.URL, "db_type": e.Backend.DBType, "auto_create": true, "migrate": true, "max_pool_size": 30}
	if _, ok := root["name"]; !ok {
		root["name"] = "e2e"
	}
	if _, ok := root["display_timezone"]; !ok {
		root["display_timezone"] = "UTC"
	}
	root["time_start"], root["time_end"] = s.TimeStart, s.TimeEnd
	venues, _ := root["venues"].(map[string]any)
	if venues == nil {
		venues = map[string]any{}
	}
	for id, snap := range e.snapshots {
		opts := map[string]any{}
		if cur, ok := venues[id].(map[string]any); ok {
			for k, v := range cur {
				opts[k] = v
			}
		}
		if !s.NoSnapshot {
			for k, v := range snap {
				opts[k] = v
			}
		}
		for k, v := range s.VenueOptions[id] {
			opts[k] = v
		}
		venues[id] = opts
	}
	root["venues"] = venues
	raw, err := yaml.Marshal(root)
	if err != nil {
		e.T.Fatal(err)
	}
	return string(raw)
}

func e2eLoadResult(t *testing.T, backend, tag, out string) *e2eResult {
	t.Helper()
	res := &e2eResult{Backend: backend, OutDir: out, Tag: tag}
	raw, err := os.ReadFile(filepath.Join(out, "detail.json"))
	if err != nil {
		t.Fatalf("detail.json: %v", err)
	}
	if err := json.Unmarshal(raw, &res.Detail); err != nil {
		t.Fatal(err)
	}
	orders, oerr := ormo.LoadOrdersGob(filepath.Join(out, "orders.gob"))
	if oerr != nil {
		t.Fatalf("orders.gob: %v", oerr)
	}
	sort.SliceStable(orders, func(i, j int) bool { return orders[i].ID < orders[j].ID })
	res.Orders = orders
	res.Dump = e2eNormalize(res)
	return res
}

// e2eNum prints 10 significant digits.
func e2eNum(v float64) string { return strconv.FormatFloat(v, 'g', 10, 64) }

// e2eNormalize is the backend-independent text of a result.
func e2eNormalize(r *e2eResult) string {
	var b strings.Builder
	// the order key of fundShortage events ends in the sid, which differs between runs and backends
	sidKey := regexp.MustCompile(`(\|\d{13})\|\d+"`)
	strip := func(s string) string { return sidKey.ReplaceAllString(strings.ReplaceAll(s, r.Tag, ""), `$1|SID"`) }
	// detail.json: scalar money/count fields only (no paths, no wall-clock times)
	skip := map[string]bool{"outDir": true, "createMS": true}
	keys := make([]string, 0, len(r.Detail))
	for k := range r.Detail {
		if !skip[k] {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		switch v := r.Detail[k].(type) {
		case float64:
			fmt.Fprintf(&b, "detail %s=%s\n", k, e2eNum(v))
		case string:
			fmt.Fprintf(&b, "detail %s=%s\n", k, strip(v))
		case bool:
			fmt.Fprintf(&b, "detail %s=%t\n", k, v)
		case map[string]any, []any:
			raw, _ := json.Marshal(v)
			fmt.Fprintf(&b, "detail %s=%s\n", k, strip(string(raw)))
		}
	}
	for _, od := range r.Orders {
		fmt.Fprintf(&b, "#%d %s %s %s short=%t status=%d enter=%s exit=%s enterAt=%d exitAt=%d init=%s cost=%s profit=%s rate=%s fee=%s/%s\n",
			od.ID, strip(od.Symbol), od.Timeframe, od.Strategy, od.Short, od.Status, od.EnterTag, od.ExitTag,
			od.EnterAt, od.ExitAt, e2eNum(od.InitPrice), e2eNum(od.QuoteCost), e2eNum(od.Profit), e2eNum(od.ProfitRate),
			e2eFee(od.Enter), e2eFee(od.Exit))
	}
	return b.String()
}

func e2eFee(ex *ormo.ExOrder) string {
	if ex == nil {
		return "-"
	}
	return fmt.Sprintf("%s@%s*%s", e2eNum(ex.Fee), e2eNum(ex.Average), e2eNum(ex.Filled))
}

// e2eCents asserts a money amount to the cent.
func e2eCents(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.IsNaN(got) || math.Abs(got-want) > 0.005 {
		t.Errorf("%s = %.6f, want %.2f", name, got, want)
	}
}
