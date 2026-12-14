package entry

// Scenario: a factor run over daily bars of session markets, end to end on both databases.
//
// The bars are stored the way the platform stores them (see doc/project/09_calendar.md): a daily bar of a session
// market is labelled with the LOCAL midnight of its trading day (Asia/Shanghai: 16:00 UTC of the day before;
// America/New_York: 05:00 UTC, 04:00 UTC after the DST change of 2024-03-10) and ends at the session close
// (15:00 / 16:00 local). The factor engine must decide at those closes: one decision per trading day, evaluations
// present, run complete, no issue.

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
)

var _ = ormo.LoadOrdersGob

type gridScenario struct {
	name, venueID, marketCfg, tz string
	market                       func(env *e2eEnv, base string) *banexg.Market
	holidays                     []int32
	dataFrom, dataTo             string // local dates of the stored daily bars [from, to)
	runFrom, runTo               string // UTC instants of time_start/time_end
}

func (g gridScenario) loc(t *testing.T) *time.Location {
	loc, err := time.LoadLocation(g.tz)
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

func (g gridScenario) localMS(t *testing.T, date string) int64 {
	at, err := time.ParseInLocation("2006-01-02", date, g.loc(t))
	if err != nil {
		t.Fatal(err)
	}
	return at.UnixMilli()
}

var gridScenarios = []gridScenario{
	{name: "cn", venueID: "tushare", marketCfg: "{data: tushare, type: spot, profile: cn_stock}", tz: "Asia/Shanghai", market: e2eCNStock,
		holidays: []int32{20240209, 20240212, 20240213, 20240214, 20240215, 20240216}, dataFrom: "2024-02-19", dataTo: "2024-04-15",
		runFrom: "2024-03-03T16:00:00Z", runTo: "2024-04-11T16:00:00Z"},
	{name: "us_dst", venueID: "alpaca", marketCfg: "{venue: alpaca, type: spot, profile: us_stock, asset: [stock]}", tz: "America/New_York",
		market:   func(env *e2eEnv, base string) *banexg.Market { return e2eUSStock(env, base, false) },
		holidays: []int32{20240219, 20240329}, dataFrom: "2024-02-12", dataTo: "2024-04-05",
		runFrom: "2024-03-04T05:00:00Z", runTo: "2024-03-28T04:00:00Z"},
}

func TestE2EFactorDailyBarsOfSessionMarkets(t *testing.T) {
	for _, g := range gridScenarios {
		t.Run(g.name, func(t *testing.T) {
			e2eRun(t, "factor_grid_"+g.name, func(env *e2eEnv) *e2eSetup {
				var markets []*banexg.Market
				for _, base := range []string{"FA", "FB", "FC", "FD", "FE", "FF"} {
					markets = append(markets, g.market(env, base))
				}
				venue := env.Venue(g.venueID, banexg.MarketSpot, markets...)
				env.SeedCalendar(venue, markets[0], 20240101, 20241231, g.holidays, nil)
				inss := env.Seed(venue)
				from, to := g.localMS(t, g.dataFrom), g.localMS(t, g.dataTo)
				var symbols []string
				for i, m := range markets {
					ins := inss[m.Symbol]
					symbols = append(symbols, ins.Symbol)
					i := i
					bars := env.SessionBars(ins, "1d", from, to, func(label int64) (o, h, l, c float64) {
						day := float64((label - from) / 86400000)
						p := 100 + float64(i+1)*day*0.3 + float64(int64(day*7+float64(i*3))%5)
						return p, p + 1, p - 1, p
					})
					env.InsertBars(ins, "1d", bars)
				}
				cfg := fmt.Sprintf(`
markets:
  m: %s
base_currency: %s
wallet_amounts: {%s: 1000000}
execution: {mode: weights, funding_policy: explicit-zero}
data: {pit_policy: static-approximation}
run_policy:
  - name: momentum-vol
    id: momentum
    engine: factor
    run_timeframes: [1d]
    params: {window: 5, k: 2}
    portfolio: {k: 2, long_notional: 1, short_notional: 0, mode: full}
    prices: {source: kline, timeframe: 1d, field: close}
    decision: {expiry_ms: 100000000}
    pairs: [%s]
`, g.marketCfg, markets[0].Quote, markets[0].Quote, strings.Join(symbols, ", "))
				// the trading days whose close lies in the run window are the decisions to expect
				grid := inss[markets[0].Symbol].Calendar().Bind(86400000)
				start, end := e2eParseUTC(t, g.runFrom), e2eParseUTC(t, g.runTo)
				wantDecisions := 0
				for label := grid.First(from); grid.BarEnd(label) <= end; label = grid.Next(label) {
					if grid.BarEnd(label) >= start {
						wantDecisions++
					}
				}
				return &e2eSetup{Config: cfg, TimeStart: g.runFrom, TimeEnd: g.runTo, NoSnapshot: false, Venues: []string{g.venueID},
					RawOut: func(t *testing.T, out string) string {
						return checkFactorGridRun(t, []string{out, out + "_1", env.DataDir}, wantDecisions)
					}}
			})
		})
	}
}

func e2eParseUTC(t *testing.T, text string) int64 {
	at, err := time.Parse(time.RFC3339, text)
	if err != nil {
		t.Fatal(err)
	}
	return at.UnixMilli()
}

// checkFactorGridRun reads the artifacts of a factor run: status, decisions, evaluations, issues.
func checkFactorGridRun(t *testing.T, roots []string, wantDecisions int) string {
	t.Helper()
	var dirs []string
	for _, root := range roots {
		if real, err := filepath.EvalSymlinks(root); err == nil {
			root = real
		}
		for _, pattern := range []string{"run.json", "*/run.json", "backtest/factor/*/run.json"} {
			found, _ := filepath.Glob(filepath.Join(root, pattern))
			dirs = append(dirs, found...)
		}
	}
	if len(dirs) != 1 {
		var all []string
		for _, root := range roots {
			if real, e := filepath.EvalSymlinks(root); e == nil {
				root = real
			}
			_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
				if err == nil && !info.IsDir() {
					all = append(all, p)
				}
				return nil
			})
		}
		t.Fatalf("run.json not found under %v: %v; files %v", roots, dirs, all)
	}
	dir := filepath.Dir(dirs[0])
	raw, err := os.ReadFile(dirs[0])
	if err != nil {
		t.Fatal(err)
	}
	var run struct {
		Status  string
		Errors  []string
		Results []struct {
			Decisions, Incomplete int
			Issues                []map[string]any
		}
	}
	if err := json.Unmarshal(raw, &run); err != nil {
		t.Fatal(err)
	}
	events, err := os.ReadFile(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	evaluations := strings.Count(string(events), `{"Kind":"evaluation"`)
	if len(run.Results) != 1 {
		t.Fatalf("results: %s", raw)
	}
	r := run.Results[0]
	if len(r.Issues) != 0 || r.Decisions != wantDecisions || r.Incomplete != 0 || evaluations == 0 {
		t.Fatalf("status=%s errors=%v decisions=%d (want %d) incomplete=%d issues=%v evaluations=%d", run.Status, run.Errors, r.Decisions, wantDecisions, r.Incomplete, r.Issues, evaluations)
	}
	return fmt.Sprintf("decisions=%d evaluations=%d", r.Decisions, evaluations)
}

var _ = orm.KindSpot
