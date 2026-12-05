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
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

func TestWorkbenchGridEnumeratesExactly(t *testing.T) {
	defs := []*core.Param{{Name: "fast", Min: 1, Max: 8, IsInt: true}, {Name: "slow", Min: 10, Max: 30}}
	overrides := map[string]TrialParameter{"slow": {Values: []float64{10, 20}}, "fast": {Values: []float64{1, 2}}}
	_, count, err := WorkbenchSpace("grid", defs, overrides)
	if err != nil || count != 4 {
		t.Fatalf("count=%d err=%v", count, err)
	}
	var rows [][2]float64
	if err := runWorkbenchGrid(overrides, count, func(params map[string]float64) (float64, *errs.Error) {
		rows = append(rows, [2]float64{params["fast"], params["slow"]})
		return 0, nil
	}); err != nil {
		t.Fatal(err)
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
	t.Setenv(WorkbenchEnv, string(raw))
	file, err := os.Create(filepath.Join(dir, "opt.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	policy := &config.RunPolicyConfig{Name: name}
	snapshot := config.NewSnapshot(&config.Config{TimeRange: &config.TimeTuple{StartMS: 10, EndMS: 20}})
	calls := 0
	_, runErr := optForPol(policy, snapshot, func(*config.Snapshot, bool, string) (*BackTest, func(), *errs.Error) {
		calls++
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "invalid combination")
	}, "grid", DefCalcOptBest, 2, file)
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
	file, err := os.CreateTemp(t.TempDir(), "opt.log.")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	policy := &config.RunPolicyConfig{Name: "sample"}
	errs := recordWorkbenchTrial(file, policy, &config.Config{TimeRange: &config.TimeTuple{StartMS: 100, EndMS: 200}}, "trial", nil,
		&BTResult{SharpeRatio: math.NaN()}, nil)
	if errs != nil {
		t.Fatal(errs)
	}
	rows, err := os.ReadFile(file.Name() + TrialFileSuffix)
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
