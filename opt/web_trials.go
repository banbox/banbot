package opt

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"gopkg.in/yaml.v3"
)

const WorkbenchEnv = "BANBOT_OPT_WORKBENCH"
const TrialFileSuffix = ".trials.jsonl"
const WindowFile = "windows.jsonl"
const WorkbenchGridLimit = 256

type TrialParameter struct {
	Min    *float64  `json:"min,omitempty"`
	Max    *float64  `json:"max,omitempty"`
	Values []float64 `json:"values,omitempty"`
}

type WorkbenchOptions struct {
	Dir        string                    `json:"dir"`
	Parameters map[string]TrialParameter `json:"parameters,omitempty"`
}

type TrialMetrics struct {
	Return   *float64 `json:"return"`
	Drawdown *float64 `json:"drawdown"`
	Orders   int      `json:"orders"`
	Sharpe   *float64 `json:"sharpe"`
}

type WorkbenchTrial struct {
	ID           string             `json:"id"`
	Group        string             `json:"group"`
	StartMS      int64              `json:"start_ms"`
	EndMS        int64              `json:"end_ms"`
	Status       string             `json:"status"`
	Params       map[string]float64 `json:"params"`
	Score        *float64           `json:"score,omitempty"`
	Metrics      *TrialMetrics      `json:"metrics,omitempty"`
	Error        string             `json:"error,omitempty"`
	ReplayPolicy string             `json:"replay_policy,omitempty"`
	ReplayPairs  *[]string          `json:"replay_pairs,omitempty"`
}

type WorkbenchWindow struct {
	TrainStartMS int64                         `json:"train_start_ms"`
	TrainEndMS   int64                         `json:"train_end_ms"`
	TestEndMS    int64                         `json:"test_end_ms"`
	Status       string                        `json:"status"`
	Policies     map[string]map[string]float64 `json:"policies,omitempty"`
	Cumulative   *TrialMetrics                 `json:"cumulative,omitempty"`
	TestOrders   int                           `json:"test_orders"`
}

func workbenchOptions() (*WorkbenchOptions, *errs.Error) {
	raw := os.Getenv(WorkbenchEnv)
	if raw == "" {
		return nil, nil
	}
	var opts WorkbenchOptions
	if err := json.Unmarshal([]byte(raw), &opts); err != nil {
		return nil, errs.New(errs.CodeParamInvalid, err)
	}
	return &opts, nil
}

func workbenchRollingDir(defaultDir string) (string, *errs.Error) {
	opts, err := workbenchOptions()
	if err != nil {
		return "", err
	}
	if opts != nil && opts.Dir != "" {
		return opts.Dir, nil
	}
	return defaultDir, nil
}

// WorkbenchSpace validates inputs both before enqueueing and in the worker.
func WorkbenchSpace(method string, defs []*core.Param, overrides map[string]TrialParameter) ([]*core.Param, int, error) {
	if method == "grid" && len(overrides) == 0 {
		return nil, 0, fmt.Errorf("grid requires at least one parameter with explicit values")
	}
	space := slices.Clone(defs)
	defsByName := make(map[string]*core.Param, len(defs))
	for _, def := range defs {
		defsByName[def.Name] = def
	}
	count := 1
	for _, name := range slices.Sorted(maps.Keys(overrides)) {
		input := overrides[name]
		def := defsByName[name]
		if def == nil {
			return nil, 0, fmt.Errorf("unknown optimization parameter %q", name)
		}
		if method == "grid" {
			if input.Min != nil || input.Max != nil || len(input.Values) == 0 || len(input.Values) > WorkbenchGridLimit/count {
				return nil, 0, fmt.Errorf("grid parameter %q requires explicit values and at most %d combinations", name, WorkbenchGridLimit)
			}
			seen := make(map[float64]bool)
			for _, value := range input.Values {
				if !validTrialParam(def, value) || seen[value] {
					return nil, 0, fmt.Errorf("invalid or duplicate grid value %g for %q", value, name)
				}
				seen[value] = true
			}
			count *= len(input.Values)
			continue
		}
		if input.Min == nil || input.Max == nil || len(input.Values) != 0 || *input.Min >= *input.Max ||
			!validTrialParam(def, *input.Min) || !validTrialParam(def, *input.Max) {
			return nil, 0, fmt.Errorf("parameter %q requires an increasing range inside [%g, %g]", name, def.Min, def.Max)
		}
		narrowed := *core.PUniform(*input.Min, *input.Max)
		narrowed.Name, narrowed.IsInt = def.Name, def.IsInt
		for i, param := range space {
			if param.Name == name {
				space[i] = &narrowed
				break
			}
		}
	}
	return space, count, nil
}

func validTrialParam(def *core.Param, value float64) bool {
	return value >= def.Min && value <= def.Max && (!def.IsInt || value == math.Round(value))
}

func runWorkbenchGrid(overrides map[string]TrialParameter, count int, run FuncOptTask) *errs.Error {
	names := slices.Sorted(maps.Keys(overrides))
	for i := range count {
		index := i
		params := make(map[string]float64, len(names))
		for j := len(names) - 1; j >= 0; j-- {
			name := names[j]
			values := overrides[name].Values
			params[name] = values[index%len(values)]
			index /= len(values)
		}
		if _, err := run(params); err != nil {
			return err
		}
	}
	return nil
}

func finiteTrialMetric(value float64) *float64 {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return nil
	}
	return &value
}

func trialMetrics(result *BTResult) *TrialMetrics {
	return &TrialMetrics{Return: finiteTrialMetric(result.TotProfitPct), Drawdown: finiteTrialMetric(result.ShowDrawDownPct),
		Orders: result.OrderNum, Sharpe: finiteTrialMetric(result.SharpeRatio)}
}

func recordWorkbenchTrial(log *os.File, pol *config.RunPolicyConfig, cfg *config.Config, id string,
	params map[string]float64, result *BTResult, runErr *errs.Error) *errs.Error {
	index := pol.Index + 1
	if childIndex, err := strconv.Atoi(strings.TrimPrefix(filepath.Ext(log.Name()), ".")); err == nil {
		index = childIndex
	}
	row := WorkbenchTrial{ID: id, Group: fmt.Sprintf("%d · %s", index, pol.Key()), StartMS: cfg.TimeRange.StartMS,
		EndMS: cfg.TimeRange.EndMS, Status: "ok", Params: maps.Clone(params)}
	if policy, err := yaml.Marshal(pol); err == nil {
		row.ReplayPolicy = string(policy)
		row.ReplayPairs = &cfg.Pairs
	}
	for key, value := range row.Params {
		if pol.IsInt(key) {
			row.Params[key] = math.Round(value)
		}
	}
	if runErr != nil {
		row.Status = "failed"
		row.Error = strings.ToValidUTF8(runErr.Short(), "?")
	} else {
		row.Score = finiteTrialMetric(result.Score())
		row.Metrics = trialMetrics(result)
		if result.OrderNum == 0 {
			row.Status = "insufficient"
		}
	}
	return appendWorkbenchRow(log.Name()+TrialFileSuffix, row)
}

func appendWorkbenchRow(path string, row any) *errs.Error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		return errs.New(errs.CodeIOWriteFail, err)
	}
	writeErr := json.NewEncoder(file).Encode(row)
	closeErr := file.Close()
	if writeErr != nil {
		return errs.New(errs.CodeIOWriteFail, writeErr)
	}
	if closeErr != nil {
		return errs.New(errs.CodeIOWriteFail, closeErr)
	}
	return nil
}
