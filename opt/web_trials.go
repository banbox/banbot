package opt

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/defs"
	"github.com/banbox/banbot/internal/trial"
	"github.com/banbox/banbot/opt/search"
	"github.com/banbox/banexg/errs"
	"gopkg.in/yaml.v3"
)

// WorkbenchEnv is the variable through which the dev Web server hands the workbench settings (WorkbenchOptions
// as JSON) to a worker process. Only the entry layer reads it; every child process gets --workbench-spec.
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

// TrialMetrics and WorkbenchTrial are the shared trial shapes; trials.jsonl rows are trial.Record values.
type TrialMetrics = trial.Metrics
type WorkbenchTrial = trial.Record

type WorkbenchWindow struct {
	TrainStartMS int64                         `json:"train_start_ms"`
	TrainEndMS   int64                         `json:"train_end_ms"`
	TestEndMS    int64                         `json:"test_end_ms"`
	Status       string                        `json:"status"`
	Policies     map[string]map[string]float64 `json:"policies,omitempty"`
	Cumulative   *TrialMetrics                 `json:"cumulative,omitempty"`
	TestOrders   int                           `json:"test_orders"`
}

// ParseWorkbenchSpec decodes the --workbench-spec value: WorkbenchOptions as JSON, or @path of a file holding it.
// An empty spec means the run is not a workbench task.
func ParseWorkbenchSpec(spec string) (*WorkbenchOptions, *errs.Error) {
	if spec == "" {
		return nil, nil
	}
	raw := []byte(spec)
	if strings.HasPrefix(spec, "@") {
		data, err := os.ReadFile(spec[1:])
		if err != nil {
			return nil, errs.New(errs.CodeIOReadFail, err)
		}
		raw = data
	}
	var opts WorkbenchOptions
	if err := json.Unmarshal(raw, &opts); err != nil {
		return nil, errs.New(errs.CodeParamInvalid, err)
	}
	return &opts, nil
}

func (o *WorkbenchOptions) rollingDir(defaultDir string) string {
	if o != nil && o.Dir != "" {
		return o.Dir
	}
	return defaultDir
}

// WorkbenchSpace validates inputs both before enqueueing and in the worker. The schema is the declared search
// space; overrides narrow ranges (random samplers) or list explicit values (grid), and are checked against it.
func WorkbenchSpace(method string, schema defs.Schema, overrides map[string]TrialParameter) (defs.Schema, int, error) {
	if method == "grid" && len(overrides) == 0 {
		return nil, 0, fmt.Errorf("grid requires at least one parameter with explicit values")
	}
	space := schema.Clone()
	count := 1
	for _, name := range slices.Sorted(maps.Keys(overrides)) {
		input := overrides[name]
		def, ok := schema.Lookup(name)
		if !ok {
			return nil, 0, fmt.Errorf("unknown optimization parameter %q", name)
		}
		if method == "grid" {
			if input.Min != nil || input.Max != nil || len(input.Values) == 0 || len(input.Values) > WorkbenchGridLimit/count {
				return nil, 0, fmt.Errorf("grid parameter %q requires explicit values and at most %d combinations", name, WorkbenchGridLimit)
			}
			seen := make(map[float64]bool)
			for _, value := range input.Values {
				if def.CheckValue(value) != nil || seen[value] {
					return nil, 0, fmt.Errorf("invalid or duplicate grid value %g for %q", value, name)
				}
				seen[value] = true
			}
			count *= len(input.Values)
			continue
		}
		if input.Min == nil || input.Max == nil || len(input.Values) != 0 || *input.Min >= *input.Max ||
			def.CheckValue(*input.Min) != nil || def.CheckValue(*input.Max) != nil {
			return nil, 0, fmt.Errorf("parameter %q requires an increasing range inside [%g, %g]", name, *def.Minimum, *def.Maximum)
		}
		narrowed, err := space.Narrow(name, *input.Min, *input.Max)
		if err != nil {
			return nil, 0, err
		}
		space = narrowed
	}
	return space, count, nil
}

// workbenchGridPoints expands the explicit values of the workbench parameters into the grid points (the last
// parameter, in name order, varies fastest).
func workbenchGridPoints(overrides map[string]TrialParameter) []map[string]float64 {
	names := slices.Sorted(maps.Keys(overrides))
	values := make(map[string][]float64, len(names))
	for _, name := range names {
		values[name] = overrides[name].Values
	}
	return search.GridPoints(names, values)
}

func finiteTrialMetric(value float64) *float64 {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return nil
	}
	return &value
}

func trialMetrics(result *BTResult) *TrialMetrics {
	return &TrialMetrics{Return: finiteTrialMetric(result.TotProfitPct), Drawdown: finiteTrialMetric(result.ShowDrawDownPct),
		Orders: result.OrderNum, Sharpe: finiteTrialMetric(result.SharpeRatio),
		Ulcer: finiteTrialPtr(result.UlcerIndex), UPI: finiteTrialPtr(result.UlcerPerformanceIndex)}
}

func finiteTrialPtr(value *float64) *float64 {
	if value == nil {
		return nil
	}
	return finiteTrialMetric(*value)
}

// optLog is one optimize log: the text rendering plus the position counters of the structured trial rows that
// are written next to it (<log>.trials.jsonl, the source of truth read by collect-opt).
type optLog struct {
	*os.File
	batch   int
	seq     int
	section string
	source  string
	detail  string // absolute directory of the detail JSON files
}

func (l *optLog) trialsPath() string { return l.Name() + TrialFileSuffix }

// index is the 1-based order of the policy group, taken from the ".N" suffix of a child log.
func (l *optLog) index(fallback int) int {
	if childIndex, err := strconv.Atoi(strings.TrimPrefix(filepath.Ext(l.Name()), ".")); err == nil {
		return childIndex
	}
	return fallback
}

func (l *optLog) detailRel(id string) string {
	return filepath.ToSlash(filepath.Join(filepath.Base(l.detail), id+".json"))
}

func (l *optLog) place(row *WorkbenchTrial) {
	row.Batch, row.Seq, row.Section, row.Source = l.batch, l.seq, l.section, l.source
}

func recordTrial(log *optLog, pol *config.RunPolicyConfig, cfg *config.Config, id string,
	params map[string]float64, result *BTResult, detail bool, runErr *errs.Error) *errs.Error {
	row := WorkbenchTrial{ID: id, Group: fmt.Sprintf("%d · %s", log.index(pol.Index+1), pol.Key()), StartMS: cfg.TimeRange.StartMS,
		EndMS: cfg.TimeRange.EndMS, Status: "ok", Params: maps.Clone(params)}
	log.place(&row)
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
		if detail {
			row.Detail = log.detailRel(id)
		}
	}
	return appendWorkbenchRow(log.trialsPath(), row)
}

// recordUnionTrial stores the evaluation of the long and short policies run together.
func recordUnionTrial(log *optLog, cfg *config.Config, id string, result *BTResult, detail bool) *errs.Error {
	row := WorkbenchTrial{ID: id, Group: fmt.Sprintf("%d · union", log.index(1)), StartMS: cfg.TimeRange.StartMS,
		EndMS: cfg.TimeRange.EndMS, Status: "ok", Params: map[string]float64{}, Phase: "union",
		Score: finiteTrialMetric(result.Score()), Metrics: trialMetrics(result)}
	log.place(&row)
	if result.OrderNum == 0 {
		row.Status = "insufficient"
	}
	if detail {
		row.Detail = log.detailRel(id)
	}
	return appendWorkbenchRow(log.trialsPath(), row)
}

// readTrialRows loads the structured trials of an optimize log. A partial last line (a writer still running) is
// ignored.
func readTrialRows(logPath string) ([]WorkbenchTrial, *errs.Error) {
	rows, err := trial.Read[WorkbenchTrial](logPath+TrialFileSuffix, false)
	if err != nil {
		var syntax *json.SyntaxError
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &syntax) || errors.As(err, &typeErr) {
			return nil, errs.New(errs.CodeUnmarshalFail, err)
		}
		return nil, errs.New(errs.CodeIOReadFail, err)
	}
	return rows, nil
}

func appendWorkbenchRow(path string, row any) *errs.Error {
	if err := trial.Append(path, row, trial.AppendOptions{Mode: 0600}); err != nil {
		return errs.New(errs.CodeIOWriteFail, err)
	}
	return nil
}
