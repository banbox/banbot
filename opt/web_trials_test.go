package opt

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/defs"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

func TestWorkbenchGridEnumeratesExactly(t *testing.T) {
	defs := defsOf(&core.Param{Name: "fast", Min: 1, Max: 8, IsInt: true}, &core.Param{Name: "slow", Min: 10, Max: 30})
	overrides := map[string]TrialParameter{"slow": {Values: []float64{10, 20}}, "fast": {Values: []float64{1, 2}}}
	_, count, err := WorkbenchSpace("grid", defs, overrides)
	if err != nil || count != 4 {
		t.Fatalf("count=%d err=%v", count, err)
	}
	var rows [][2]float64
	for _, params := range workbenchGridPoints(overrides) {
		rows = append(rows, [2]float64{params["fast"], params["slow"]})
	}
	want := [][2]float64{{1, 10}, {1, 20}, {2, 10}, {2, 20}}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("grid=%v, want %v", rows, want)
	}
	for name, values := range map[string][]float64{"duplicate": {2, 2}, "fractional": {1.5}, "outside": {9}, "nan": {math.NaN()}} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := WorkbenchSpace("grid", defs, map[string]TrialParameter{"fast": {Values: values}}); err == nil {
				t.Fatalf("invalid values accepted: %v", values)
			}
		})
	}
	tooMany := make([]float64, WorkbenchGridLimit+1)
	if _, _, err := WorkbenchSpace("grid", defs, map[string]TrialParameter{"fast": {Values: tooMany}}); err == nil {
		t.Fatal("unbounded grid accepted")
	}
}

func TestWorkbenchFailedGridTrialsAreWrittenByRunner(t *testing.T) {
	const name = "workbench_failed_grid_test"
	strat.RegisterStrategy(name, func(pol *config.RunPolicyConfig) *strat.TradeStrat {
		pol.DefInt("lookback", 3, core.PUniform(1, 8))
		return &strat.TradeStrat{}
	})
	dir := t.TempDir()
	raw, err := json.Marshal(WorkbenchOptions{Dir: dir, Parameters: map[string]TrialParameter{"lookback": {Values: []float64{2, 4}}}})
	if err != nil {
		t.Fatal(err)
	}
	workbench, parseErr := ParseWorkbenchSpec(string(raw))
	if parseErr != nil {
		t.Fatal(parseErr)
	}
	file, err := createOptLog(filepath.Join(dir, "opt.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	policy := &config.RunPolicyConfig{Name: name}
	snapshot := config.NewSpec(&config.Config{TimeRange: &config.TimeTuple{StartMS: 10, EndMS: 20}})
	calls := 0
	runner := NewTrialRunner(func(*config.Spec, BacktestOptions) (*BackTest, func(), *errs.Error) {
		calls++
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "invalid combination")
	}, 1)
	run := newOptRun(&config.CmdArgs{Sampler: "grid", Picker: DefCalcOptBest, OptRounds: 2}, optSettings{workbench: workbench}, snapshot, runner)
	_, runErr := run.optForPol(policy, snapshot, file)
	if calls != 2 || runErr == nil {
		t.Fatalf("calls=%d err=%v", calls, runErr)
	}
	rows, err := os.ReadFile(file.Name() + TrialFileSuffix)
	if err != nil {
		t.Fatal(err)
	}
	for index, line := range strings.Split(strings.TrimSpace(string(rows)), "\n") {
		var trial WorkbenchTrial
		if err := json.Unmarshal([]byte(line), &trial); err != nil {
			t.Fatal(err)
		}
		if trial.Status != "failed" || trial.Metrics != nil || !strings.Contains(trial.Error, "invalid combination") ||
			trial.Params["lookback"] != float64(2+2*index) {
			t.Fatalf("unexpected trial: %+v", trial)
		}
	}
}

func TestWorkbenchTrialWritesMissingMetricsAsNull(t *testing.T) {
	raw, err := os.CreateTemp(t.TempDir(), "opt.log.")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	file := &optLog{File: raw}
	policy := &config.RunPolicyConfig{Name: "sample"}
	errs := recordTrial(file, policy, &config.Config{TimeRange: &config.TimeTuple{StartMS: 100, EndMS: 200}}, "trial", nil,
		&BTResult{SharpeRatio: math.NaN()}, false, nil)
	if errs != nil {
		t.Fatal(errs)
	}
	rows, err := os.ReadFile(raw.Name() + TrialFileSuffix)
	if err != nil {
		t.Fatal(err)
	}
	var result WorkbenchTrial
	if err := json.Unmarshal(rows, &result); err != nil {
		t.Fatal(err)
	}
	if result.Status != "insufficient" || result.Metrics == nil || result.Metrics.Sharpe != nil || result.Score == nil {
		t.Fatalf("unexpected row: %s", rows)
	}
}

func TestTrialRowsRoundTripThroughOptLog(t *testing.T) {
	dir := t.TempDir()
	log, err := createOptLog(filepath.Join(dir, "opt.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	log.batch, log.seq, log.section, log.source = 2, 5, "Demo:l/1h/BTC/USDT", "src-key"
	pol := &config.RunPolicyConfig{Name: "Demo", Dirt: "long", RunTimeframes: []string{"1h"}, Pairs: []string{"BTC/USDT"}}
	cfg := &config.Config{TimeRange: &config.TimeTuple{StartMS: 100, EndMS: 200}}
	params := map[string]float64{"fast": 3, "ratio": 0.30000000000000004}
	if err := recordTrial(log, pol, cfg, "t1", params, &BTResult{OrderNum: 4, TotProfitPct: 12.5}, true, nil); err != nil {
		t.Fatal(err)
	}
	if err := recordUnionTrial(log, cfg, "u1", &BTResult{OrderNum: 2}, false); err != nil {
		t.Fatal(err)
	}
	// a partial last line from a writer that is still running is ignored
	f, err := os.OpenFile(log.trialsPath(), os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"id":"par`)
	f.Close()
	rows, rerr := readTrialRows(log.Name())
	if rerr != nil || len(rows) != 2 {
		t.Fatalf("rows = %d, err = %v", len(rows), rerr)
	}
	got := rows[0]
	if got.ID != "t1" || got.Batch != 2 || got.Seq != 5 || got.Section != "Demo:l/1h/BTC/USDT" || got.Source != "src-key" ||
		got.Detail != "detail/t1.json" || got.Params["ratio"] != params["ratio"] || got.Metrics == nil || *got.Metrics.Return != 12.5 {
		t.Fatalf("round trip lost fields: %+v", got)
	}
	if rows[1].Phase != "union" || rows[1].Detail != "" || len(rows[1].Params) != 0 {
		t.Fatalf("union row = %+v", rows[1])
	}
	// creating the log again drops the rows of the earlier run
	again, err := createOptLog(log.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	if _, rerr := readTrialRows(log.Name()); rerr == nil {
		t.Fatal("stale trial rows survived a new optimize run")
	}
}

func defsOf(params ...*core.Param) defs.Schema { return defs.SchemaFromHyper(params) }
