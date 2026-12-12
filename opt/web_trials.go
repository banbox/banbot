package opt

import (
	"bytes"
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

type TrialMetrics struct {
	Return   *float64 `json:"return"`
	Drawdown *float64 `json:"drawdown"`
	Orders   int      `json:"orders"`
	Sharpe   *float64 `json:"sharpe"`
	Ulcer    *float64 `json:"ulcer,omitempty"`
	UPI      *float64 `json:"upi,omitempty"`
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
	// The fields below locate the evaluation inside its optimize log; collect-opt rebuilds the winners from them.
	Batch   int    `json:"batch,omitempty"`   // optimize call of the log (one per source run policy)
	Seq     int    `json:"seq,omitempty"`     // section of the log (one per optimized policy, direction or union)
	Section string `json:"section,omitempty"` // policy key of the section: name[:l|:s]/timeframes/pairs
	Phase   string `json:"phase,omitempty"`   // "union" for the evaluation of the long and short policies together
	Source  string `json:"source,omitempty"`  // policySourceKey of the source run policy
	Detail  string `json:"detail,omitempty"`  // detail JSON of the evaluation, relative to the log directory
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
	data, err := os.ReadFile(logPath + TrialFileSuffix)
	if err != nil {
		return nil, errs.New(errs.CodeIOReadFail, err)
	}
	var rows []WorkbenchTrial
	for len(data) > 0 {
		end := bytes.IndexByte(data, '\n')
		if end < 0 {
			break
		}
		line := bytes.TrimSpace(data[:end])
		data = data[end+1:]
		if len(line) == 0 {
			continue
		}
		var row WorkbenchTrial
		if err = json.Unmarshal(line, &row); err != nil {
			return nil, errs.New(errs.CodeUnmarshalFail, err)
		}
		rows = append(rows, row)
	}
	return rows, nil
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
