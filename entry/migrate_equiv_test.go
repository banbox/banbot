package entry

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

import (
	"bufio"
	"compress/gzip"
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/banbox/banbot/opt/repro"
	_ "github.com/banbox/banbot/strat/migrate/testdata/equiv/new/strat" // registers the group "eqv"
	"github.com/banbox/banexg"
)

const migrateEquivDir = "../strat/migrate/testdata/equiv"

// migrateEquivDrawdownTol is the tolerance of the maximum drawdown (percentage points) in this test. The symbols of a
// run carry the run tag (the harness needs unique symbols), so the per-bar processing order of the symbols, a hash
// of bar time and symbol, differs from the old engine's run on plain symbols. Orders, amounts and profit are not
// affected; the equity curve sampled between two symbols' updates of a bar is (drawdowns 0.0206 vs 0.0212-0.0221 for
// trail_stop). scripts/migrate_equiv/run.sh compares with plain symbols and the default 0.001 tolerance.
const migrateEquivDrawdownTol = 0.02

var migrateEquivBases = []string{"BTC", "ETH", "SOL"}

// migrateEquivCases are the cases of old/cases (those of old/cases_real need other data or the real old binary).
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

// migrateEquivMarkets reads the bundled market snapshot with the run tag in every base asset, so the symbols are
// unique to this run like those of the other end-to-end scenarios.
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

func TestMigrateEquivalence(t *testing.T) {
	bars := readMigrateEquivBars(t)
	var explained []repro.ExplainedDiff
	raw, err := os.ReadFile(filepath.Join(migrateEquivDir, "explained.json"))
	if err != nil || json.Unmarshal(raw, &explained) != nil {
		t.Fatalf("explained.json: %v", err)
	}
	for _, name := range migrateEquivCases(t) {
		name := name
		t.Run(name, func(t *testing.T) {
			cfgRaw, err := os.ReadFile(filepath.Join(migrateEquivDir, "new/cases", name+".yml"))
			if err != nil {
				t.Fatal(err)
			}
			e2eRun(t, "migrate_equiv_"+name, func(env *e2eEnv) *e2eSetup {
				ms := migrateEquivMarkets(t, env.Tag)
				v := env.Venue("binance", banexg.MarketLinear, ms...)
				inss := env.Seed(v)
				cfg := string(cfgRaw)
				byKey := map[string][]e2eBar{}
				for _, b := range bars {
					byKey[b.symbol+"|"+b.tf] = append(byKey[b.symbol+"|"+b.tf], b.bar)
				}
				for _, base := range migrateEquivBases {
					old, tagged := base+"/USDT:USDT", base+env.Tag+"/USDT:USDT"
					cfg = strings.ReplaceAll(cfg, old, tagged)
					for _, tf := range []string{"15m", "1h", "1d"} {
						list := byKey[old+"|"+tf]
						if len(list) == 0 {
							t.Fatalf("no %s bars of %s in the fixture", tf, old)
						}
						env.InsertBars(inss[tagged], tf, list)
					}
				}
				return &e2eSetup{Config: cfg, TimeStart: "20240205", TimeEnd: "20240214",
					RawOut: func(t *testing.T, out string) string { return compareMigrateEquiv(t, out, env.Tag, name, explained) }}
			})
		})
	}
}

// compareMigrateEquiv compares the orders.csv and detail.json of one run (run tag removed from the symbols) with the
// old engine's golden of the case and returns the normalized orders for the comparison between the databases.
func compareMigrateEquiv(t *testing.T, out, tag, name string, explained []repro.ExplainedDiff) string {
	t.Helper()
	ordersRaw, err := os.ReadFile(filepath.Join(out, "orders.csv"))
	if err != nil {
		t.Fatal(err)
	}
	orders := strings.ReplaceAll(string(ordersRaw), tag, "")
	// the sid column differs between databases; the dump compared between them leaves it out
	var dump strings.Builder
	for _, line := range strings.Split(strings.TrimSpace(orders), "\n") {
		_, rest, _ := strings.Cut(line, ",")
		dump.WriteString(rest + "\n")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "orders.csv"), []byte(orders), 0o644); err != nil {
		t.Fatal(err)
	}
	if detail, derr := os.ReadFile(filepath.Join(out, "detail.json")); derr == nil {
		_ = os.WriteFile(filepath.Join(dir, "detail.json"), detail, 0o644)
	}
	res, err := repro.CompareOrderDirsTol(filepath.Join(migrateEquivDir, "golden", name), dir, repro.ExplainedFor(explained, name+"@fixture"), migrateEquivDrawdownTol)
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
	return dump.String()
}
