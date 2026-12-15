package equiv

// Equivalence of converted projects with the old engine (v0.9.7), on both databases and without the old binary.
//
// strat/migrate/testdata/equiv holds
//   - old/       the v0.9.7 strategies (.go.txt) and one backtest configuration per case,
//   - new/       their conversion by `tool migrate-strategy` (checked by cli/tool TestMigrateEquivalenceProjectGolden),
//   - data/      three binance USDT-perpetual symbols (BTC, ETH, SOL) of real 15m/1h/1d klines and their market snapshot,
//   - golden/    orders.csv and the headline figures of detail.json that the OLD engine wrote for each case on exactly
//     these bars (scripts/migrate_equiv/golden.sh regenerates them),
//   - explained.json  the documented differences.
//
// Each case seeds the bars, runs the converted configuration with the converted strategies through the production
// back-test entry, and compares order by order (entry/exit time, tag, price, amount, fees, profit) plus total profit,
// maximum drawdown and order count with the old engine's result. scripts/migrate_equiv/run.sh does the same against
// the real old binary on a larger window.
//
// Coverage split (the whole file runs in well under a minute): TimescaleDB runs every case with the plain symbols of the
// golden run and the default drawdown tolerance; QuestDB (a shared server, so its symbols carry a run tag) runs a
// two-case smoke that exercises the storage read path and compares the orders strictly. The tag changes the hash
// order of the symbols within one bar (see migrateEquivDrawdownTol).

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/opt/repro"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/schemas"
	ormStorage "github.com/banbox/banbot/orm/storage"
	_ "github.com/banbox/banbot/strat/migrate/testdata/equiv/new/strat" // registers the group "eqv"
	"github.com/banbox/banexg"
	"gopkg.in/yaml.v3"
)

const migrateEquivDir = "../testdata/equiv"

var migrateEquivBases = []string{"BTC", "ETH", "SOL"}

// migrateEquivSmoke are the cases QuestDB runs.
var migrateEquivSmoke = map[string]bool{"demo_er": true, "sl_tp": true}

// migrateEquivDrawdownTol is the drawdown tolerance (percentage points) of a run whose symbols carry the run tag.
// Why: the equity curve is sampled once per bar time, right after the FIRST feed of the new bar time
// (opt.BackTestLite.FeedDataSeries sets checkWallets when curTime advances; BackTest.FeedDataSeries then calls logState
// after that one feed), and the feeds of one bar time are ordered by a hash of (seed, bar time, symbol)
// (data/replay.BarPriority). A sample therefore values the open orders of the symbols fed later at their previous
// bar's prices and the first symbol's order at its new price. Which symbol is first depends on the symbol names, so a
// tagged symbol set moves the sampled points of the curve (drawdowns 0.0206 vs 0.0212-0.0221 for trail_stop) while
// the orders, amounts and profit, which do not depend on the sampling, stay identical. This is deterministic for a
// fixed symbol set and seed (the same in v0.9.7) and is why the TimescaleDB run, which can use the plain symbols, keeps
// the default tolerance of 0.001.
const migrateEquivDrawdownTol = 0.02

func migrateEquivCases(t *testing.T) []string {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(migrateEquivDir, "old/cases/*.yml"))
	if len(files) < 6 {
		t.Fatalf("equivalence cases missing: %v", files)
	}
	var names []string
	for _, f := range files {
		names = append(names, strings.TrimSuffix(filepath.Base(f), ".yml"))
	}
	sort.Strings(names)
	return names
}

type migrateEquivBar struct {
	symbol, tf string
	bar        e2eBar
}

func readMigrateEquivBars(t *testing.T) []migrateEquivBar {
	t.Helper()
	f, err := os.Open(filepath.Join(migrateEquivDir, "data/bars.csv.gz"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(bufio.NewReader(zr)).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	num := func(s string) float64 {
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			t.Fatalf("bars.csv.gz: %v", err)
		}
		return v
	}
	var out []migrateEquivBar
	for _, r := range rows { // exchange,market,symbol,tf,time,open,high,low,close,volume,quote,buy_volume,trade_num
		ms, err := strconv.ParseInt(r[4], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, migrateEquivBar{symbol: r[2], tf: r[3],
			bar: e2eBar{MS: ms, O: num(r[5]), H: num(r[6]), L: num(r[7]), C: num(r[8]), V: num(r[9])}})
	}
	return out
}

// migrateEquivMarkets reads the bundled market snapshot with tag appended to every base asset ("" keeps the plain
// symbols of the golden run).
func migrateEquivMarkets(t *testing.T, tag string) []*banexg.Market {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(migrateEquivDir, "data/markets.json"))
	if err != nil {
		t.Fatal(err)
	}
	var snap struct {
		Markets banexg.MarketMap `json:"markets"`
	}
	if err := json.Unmarshal(raw, &snap); err != nil {
		t.Fatal(err)
	}
	var out []*banexg.Market
	for _, base := range migrateEquivBases {
		m := snap.Markets[base+"/USDT:USDT"]
		if m == nil {
			t.Fatalf("market snapshot lacks %s", base)
		}
		cp := *m
		cp.ID, cp.LowercaseID = base+tag+"USDT", strings.ToLower(base+tag+"USDT")
		cp.Symbol, cp.Base, cp.BaseID = base+tag+"/USDT:USDT", base+tag, base+tag
		out = append(out, &cp)
	}
	return out
}

func migrateEquivBackends(t *testing.T) []e2eBackend {
	t.Helper()
	testutil.RequireIntegration(t)
	var out []e2eBackend
	if u := os.Getenv(e2eEnvPG); u != "" {
		out = append(out, e2eBackend{Name: "timescale", URL: u, DBType: "timescale"})
	}
	if u := os.Getenv(e2eEnvQDB); u != "" {
		out = append(out, e2eBackend{Name: "questdb", URL: u, DBType: "questdb"})
	}
	if len(out) == 0 {
		t.Skipf("set %s and/or %s to run the migration equivalence test on a real database", e2eEnvPG, e2eEnvQDB)
	}
	return out
}

func TestMigrateEquivalence(t *testing.T) {
	bars := readMigrateEquivBars(t)
	var explained []repro.ExplainedDiff
	raw, err := os.ReadFile(filepath.Join(migrateEquivDir, "explained.json"))
	if err != nil || json.Unmarshal(raw, &explained) != nil {
		t.Fatalf("explained.json: %v", err)
	}
	backends := migrateEquivBackends(t)
	tag := "E2" + strings.ToUpper(strconv.FormatInt(time.Now().UnixNano()/1000, 36))
	for idx, name := range migrateEquivCases(t) {
		for _, b := range backends {
			idx, name, b := idx, name, b
			if b.Name == "questdb" && !migrateEquivSmoke[name] {
				continue
			}
			t.Run(name+"/"+b.Name, func(t *testing.T) {
				cfgRaw, err := os.ReadFile(filepath.Join(migrateEquivDir, "new/cases", name+".yml"))
				if err != nil {
					t.Fatal(err)
				}
				symTag, tol := "", 0.0 // plain symbols: the golden run's hash order, default tolerance
				if b.Name == "questdb" {
					symTag, tol = tag+"C"+strconv.Itoa(idx), migrateEquivDrawdownTol
				}
				runMigrateEquivCase(t, b, tag+"C"+strconv.Itoa(idx), symTag, name, string(cfgRaw), bars, repro.ExplainedFor(explained, name+"@fixture-"+b.Name), tol)
			})
		}
	}
}

func runMigrateEquivCase(t *testing.T, b e2eBackend, runTag, symTag, name, cfgText string, bars []migrateEquivBar, explained []repro.ExplainedDiff, drawdownTol float64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	t.Cleanup(cancel)
	b, dir := e2eIsolate(t, b, runTag)
	dbCfg := &config.DatabaseConfig{Url: b.URL, DbType: b.DBType, AutoCreate: true, Migrate: true, MaxPoolSize: 30}
	storage, err := ormStorage.OpenStorage(ctx, dbCfg, dir)
	if err != nil {
		t.Fatalf("open %s: %v", b.Name, err)
	}
	t.Cleanup(storage.Close)
	if err := storage.EnsureSchema(ctx, dbCfg, schemas.RefSteps()); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	env := &e2eEnv{T: t, Backend: b, Tag: runTag, DataDir: dir, Ctx: ctx, Storage: storage, DB: dbCfg,
		Catalog:   ormCatalog.NewCatalogWithStorage(storage, ormCatalog.NewSIDAllocatorForStorage(storage.Identity(), dir), ""),
		venues:    map[string]*e2eVenue{},
		snapshots: map[string]map[string]any{}}
	if err := ormCatalog.BindExSymbolRecoveryDir(env.Catalog, dir); err != nil {
		t.Fatal(err)
	}
	v := env.Venue("binance", banexg.MarketLinear, migrateEquivMarkets(t, symTag)...)
	inss := env.Seed(v)
	byKey := map[string][]e2eBar{}
	for _, bar := range bars {
		byKey[bar.symbol+"|"+bar.tf] = append(byKey[bar.symbol+"|"+bar.tf], bar.bar)
	}
	for _, base := range migrateEquivBases {
		old, tagged := base+"/USDT:USDT", base+symTag+"/USDT:USDT"
		cfgText = strings.ReplaceAll(cfgText, old, tagged)
		for _, tf := range []string{"15m", "1h", "1d"} {
			list := byKey[old+"|"+tf]
			if len(list) == 0 {
				t.Fatalf("no %s bars of %s in the fixture", tf, old)
			}
			env.InsertBars(inss[tagged], tf, list)
		}
	}
	out := t.TempDir()
	args := entry.RunOptions{Process: entry.Process{Load: config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: env.configText(cfgText)}, NetOff: true}, Out: out}
	if runErr := entry.RunBackTest(args); runErr != nil {
		t.Fatalf("RunBackTest on %s: %v", b.Name, runErr)
	}
	compareMigrateEquiv(t, out, symTag, name, explained, drawdownTol)
}

// configText adds the database, the venue snapshot and the window of the harness to the converted configuration.
func (e *e2eEnv) configText(cfg string) string {
	var root map[string]any
	if err := yaml.Unmarshal([]byte(cfg), &root); err != nil {
		e.T.Fatalf("converted config: %v", err)
	}
	root["database"] = map[string]any{"url": e.Backend.URL, "db_type": e.Backend.DBType, "auto_create": true, "migrate": true, "max_pool_size": 30}
	root["name"], root["display_timezone"] = "migrate_equiv", "UTC"
	root["time_start"], root["time_end"] = "20240205", "20240214"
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
		for k, v := range snap {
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

// compareMigrateEquiv compares the orders.csv and detail.json of one run (symTag removed from the symbols) with the old
// engine's golden of the case.
func compareMigrateEquiv(t *testing.T, out, symTag, name string, explained []repro.ExplainedDiff, drawdownTol float64) {
	t.Helper()
	ordersRaw, err := os.ReadFile(filepath.Join(out, "orders.csv"))
	if err != nil {
		t.Fatal(err)
	}
	orders := string(ordersRaw)
	if symTag != "" {
		orders = strings.ReplaceAll(orders, symTag, "")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "orders.csv"), []byte(orders), 0o644); err != nil {
		t.Fatal(err)
	}
	if detail, derr := os.ReadFile(filepath.Join(out, "detail.json")); derr == nil {
		_ = os.WriteFile(filepath.Join(dir, "detail.json"), detail, 0o644)
	}
	golden := filepath.Join(migrateEquivDir, "golden", name)
	var res *repro.OrdersComparison
	if drawdownTol > 0 {
		res, err = repro.CompareOrderDirsTol(golden, dir, explained, drawdownTol)
	} else {
		res, err = repro.CompareOrderDirs(golden, dir, explained)
	}
	if err != nil {
		t.Fatal(err)
	}
	if res.OldOrders < 3 {
		t.Fatalf("golden of %s has only %d orders: the case proves nothing", name, res.OldOrders)
	}
	if !res.Equal {
		js, _ := json.MarshalIndent(res, "", " ")
		t.Fatalf("converted %s differs from the old engine:\n%s", name, js)
	}
}
