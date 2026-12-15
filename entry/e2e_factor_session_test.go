package entry

// Scenario: the read-only factor session queries (factor-values, screen) on the stored daily bars of a session
// market, on both databases: what they report equals what the replay of the same configuration wrote as its
// by-product (panel rows) and into its decisions (the screen funnel report), and a research run directory is
// indexed by its manifest.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banexg"
)

func TestE2EFactorValuesAndScreenOnStoredBars(t *testing.T) {
	g := gridScenarios[0]
	e2eRun(t, "factor_session_"+g.name, func(env *e2eEnv) *e2eSetup {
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
			env.InsertBars(ins, "1d", env.SessionBars(ins, "1d", from, to, func(label int64) (o, h, l, c float64) {
				day := float64((label - from) / 86400000)
				p := 100 + float64(i+1)*day*0.3 + float64(int64(day*7+float64(i*3))%5)
				return p, p + 1, p - 1, p
			}))
		}
		cfg := fmt.Sprintf(`
markets:
  m: %s
base_currency: %s
wallet_amounts: {%s: 1000000}
execution: {mode: weights, funding_policy: explicit-zero}
data: {pit_policy: static-approximation}
run_policy:
  - name: screened
    id: screened
    engine: factor
    run_timeframes: [1d]
    portfolio: {k: 1, long_notional: 1, short_notional: 0, mode: full}
    prices: {source: kline, timeframe: 1d, field: close}
    decision: {expiry_ms: 100000000}
    pairs: [%s]
    expressions:
      schema_version: 1
      timeframe: 1d
      bindings:
        kline: {source: kline, timeframe: 1d}
      outputs:
        mom: "cs.zscore(ts.return(kline.close, 3))"
    screen:
      steps:
        - {name: above_mean, expr: "kline.close > ts.sma(kline.close, 4)"}
      rank: {expr: "ts.return(kline.close, 3)", order: desc}
      top: 3
`, g.marketCfg, markets[0].Quote, markets[0].Quote, strings.Join(symbols, ", "))
		setup := &e2eSetup{Config: cfg, TimeStart: g.runFrom, TimeEnd: g.runTo, Venues: []string{g.venueID}}
		setup.RawOut = func(t *testing.T, out string) string {
			opts := RunOptions{Process: Process{Load: config.LoadOptions{NoDefault: true, DataDir: env.DataDir, ConfigData: env.configText(setup)}, NetOff: true}}
			return checkFactorSessionQueries(t, out+"_1", opts)
		}
		return setup
	})
}

func checkFactorSessionQueries(t *testing.T, runDir string, opts RunOptions) string {
	t.Helper()
	manifest, err := research.ReadRunManifest(os.DirFS(runDir))
	if err != nil || manifest.Command != "backtest" || manifest.Find(research.RoleEvents) != "events.jsonl" {
		t.Fatalf("run manifest = %+v err = %v", manifest, err)
	}
	raw, err := os.ReadFile(filepath.Join(runDir, "events.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	decisions := parseScreenDecisions(t, raw)
	if len(decisions) < 12 {
		t.Fatalf("decisions = %d", len(decisions))
	}
	// the panel rows the run wrote
	var panel []panelRow
	for _, line := range bytes.Split(raw, []byte{'\n'}) {
		if !bytes.HasPrefix(line, []byte(`{"SnapshotID"`)) {
			continue
		}
		var r struct {
			DecisionTime int64
			SID          int32
			Column       string
			Value        *float64
			Validity     string
		}
		if err := json.Unmarshal(line, &r); err != nil {
			t.Fatal(err)
		}
		panel = append(panel, panelRow{r.DecisionTime, r.SID, r.Column, r.Value, r.Validity})
	}
	if len(panel) == 0 {
		t.Fatal("the run wrote no panel rows")
	}
	lo, hi := decisions[6].At, decisions[9].At
	sid := panel[0].SID
	got, err := QueryFactorValues(context.Background(), opts, FactorValuesRequest{SIDs: []int32{sid}, From: rfc3339(lo), To: rfc3339(hi)})
	if err != nil {
		t.Fatal(err)
	}
	var want []panelRow
	for _, r := range panel {
		if r.SID == sid && r.TimeMS >= lo && r.TimeMS <= hi {
			want = append(want, r)
		}
	}
	if len(want) == 0 || len(got.Rows) != len(want) {
		t.Fatalf("factor-values rows = %d, the run wrote %d", len(got.Rows), len(want))
	}
	for i, r := range got.Rows {
		w := want[i]
		if r.TimeMS != w.TimeMS || r.SID != w.SID || r.Column != w.Column || r.Validity.String() != w.Validity || (r.Value == nil) != (w.Value == nil) || (r.Value != nil && *r.Value != *w.Value) {
			t.Fatalf("row %d: factor-values %+v, run %+v", i, r, w)
		}
	}
	// the screen preview at a decision time equals the funnel the run reported there
	d := decisions[9]
	preview, err := QueryScreen(context.Background(), opts, ScreenRequest{AsOf: rfc3339(d.At)})
	if err != nil {
		t.Fatal(err)
	}
	var selected []int32
	var names []string
	for _, n := range preview.Selected {
		selected = append(selected, n.SID)
		names = append(names, n.Symbol)
		if !strings.Contains(n.Symbol, "FA") && !strings.Contains(n.Symbol, "FB") && !strings.Contains(n.Symbol, "FC") &&
			!strings.Contains(n.Symbol, "FD") && !strings.Contains(n.Symbol, "FE") && !strings.Contains(n.Symbol, "FF") {
			t.Fatalf("selected symbol %q", n.Symbol)
		}
	}
	if preview.DecisionTimeMS != d.At || !slices.Equal(selected, append([]int32{}, d.Report.Selected...)) || len(preview.Steps) != len(d.Report.Steps) {
		t.Fatalf("screen preview %+v differs from the run's funnel %+v", preview, d.Report)
	}
	for i, s := range preview.Steps {
		if s.Remaining != d.Report.Steps[i].Remaining || s.Invalid != d.Report.Steps[i].Invalid {
			t.Fatalf("step %d: preview %+v, run %+v", i, s, d.Report.Steps[i])
		}
	}
	return fmt.Sprintf("rows=%d selected=%v steps=%d", len(got.Rows), names, len(preview.Steps))
}
