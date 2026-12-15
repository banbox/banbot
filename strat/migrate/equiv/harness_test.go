package equiv

// A minimal copy of the seeding side of the entry package's end-to-end harness (entry/e2e_realdb_harness_test.go,
// unexported there): a private TimescaleDB database or the locked shared QuestDB, an offline venue with a market
// snapshot, the instrument master and bars written through the production writers. The equivalence test lives in
// this package so that it does not add its minutes to ./entry.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/internal/testenv"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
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
	n, ierr := series.On(sess).Insert(context.Background(), series.InsertRequest{TimeFrame: tf, Ins: ins, Rows: rows, AggBig: false})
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
