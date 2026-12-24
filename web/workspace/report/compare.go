package report

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	workspacetask "github.com/banbox/banbot/web/workspace/task"
	"gopkg.in/yaml.v3"
)

// CompareLimit is the most backtests one comparison takes.
const CompareLimit = 8

// Snapshot returns the configuration a task ran with: the copy stored with the task, else the
// config.yml saved in its report directories.
func (l Layout) Snapshot(task *ormu.Task) (string, error) {
	if task.Config != "" {
		if len(task.Config) > SnapshotLimit {
			return "", ErrInvalidSnapshot
		}
		return task.Config, nil
	}
	dirs, err := l.ReportDirs(task)
	if err != nil {
		return "", err
	}
	dir, err := l.BaseDir(task)
	if err != nil {
		return "", err
	}
	root, err := filepath.Abs(l.DataDir)
	if err != nil {
		return "", err
	}
	for _, candidate := range append([]string{dir}, dirs...) {
		rel, relErr := filepath.Rel(root, candidate)
		if relErr != nil {
			return "", relErr
		}
		raw, readErr := ReadSnapshot(root, filepath.Join(rel, "config.yml"))
		if !os.IsNotExist(readErr) {
			return string(raw), readErr
		}
	}
	return "", fmt.Errorf("backtest config snapshot not found: %w", ErrNotFound)
}

// Separate reports whether the task ran its policies as separate reports.
func Separate(task *ormu.Task) bool {
	var info struct{ Separate bool }
	_ = json.Unmarshal([]byte(task.Info), &info)
	return info.Separate || workspacetask.ArgsSeparate(task.Args)
}

// ConfigFingerprint hashes the canonical form of a configuration snapshot.
func ConfigFingerprint(snapshot string) any {
	var fields map[string]any
	if yaml.Unmarshal([]byte(snapshot), &fields) != nil || len(fields) == 0 {
		return nil
	}
	raw, err := yaml.Marshal(fields)
	if err != nil {
		return nil
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
}

// InputFingerprint hashes everything that determines a task's result.
func InputFingerprint(task *ormu.Task, inputs map[string]any) any {
	if inputs["configFingerprint"] == nil || inputs["strategyVersion"] == nil ||
		inputs["timeWindow"] == nil {
		return nil
	}
	raw, err := json.Marshal([]any{"banbot-research-input-v1", inputs["configFingerprint"], inputs["strategyVersion"],
		inputs["binaryVersion"], task.StartAt, task.StopAt, task.Pairs, task.Periods, Separate(task)})
	if err != nil {
		return nil
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
}

// RunInfo is the comparison evidence of one task shown beside its report.
func (s *Service) RunInfo(task *ormu.Task) map[string]any {
	row := s.CompareRow(task)
	var runtime struct{ RunDurationMS *int64 }
	_ = json.Unmarshal([]byte(task.Info), &runtime)
	return map[string]any{"inputs": row.Inputs, "totalFee": row.Metrics["totFee"], "durationMS": runtime.RunDurationMS}
}

// ParseCompareIDs splits a comma separated list of 2 to CompareLimit distinct positive task IDs.
func ParseCompareIDs(text string) ([]int64, error) {
	parts := strings.Split(text, ",")
	if len(parts) < 2 || len(parts) > CompareLimit {
		return nil, &ArgError{"ids", "compare requires 2 to 8 backtest IDs"}
	}
	ids := make([]int64, len(parts))
	for i, part := range parts {
		id, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64)
		if err != nil {
			return nil, &ArgError{"ids", "compare requires distinct positive backtest IDs"}
		}
		ids[i] = id
	}
	return ids, nil
}

// CompareRow is the comparison view of one backtest.
type CompareRow struct {
	ID        int64               `json:"id"`
	Status    int64               `json:"status"`
	Inputs    map[string]any      `json:"inputs"`
	Metrics   map[string]*float64 `json:"metrics"`
	HasAssets bool                `json:"hasAssets"`
	// NoData marks a run that processed no candle: its metrics (except orderNum) are null, so no delta uses them.
	NoData bool `json:"no_data,omitempty"`
}

// Comparison lines up backtests and names the inputs that differ.
type Comparison struct {
	Tasks       []CompareRow     `json:"tasks"`
	Differences []string         `json:"differences"`
	Warnings    []CompareWarning `json:"warnings,omitempty"`
}

// CompareWarning flags compared tasks that cannot be read as results.
type CompareWarning struct {
	Code      string  `json:"code"`
	TaskIDs   []int64 `json:"task_ids"`
	Message   string  `json:"message"`
	MessageZh string  `json:"messageZh"`
}

// noDataWarning names the compared tasks that processed no candle.
func noDataWarning(rows []CompareRow) []CompareWarning {
	var ids []int64
	for _, row := range rows {
		if row.NoData {
			ids = append(ids, row.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	return []CompareWarning{{Code: "NO_DATA", TaskIDs: ids,
		Message:   "Some compared runs processed no candle and have no result; their metrics are left empty and are not compared.",
		MessageZh: "部分回测没有处理任何 K 线，没有结果；其指标留空，不参与比较。"}}
}

// Compare lines up the inputs and metrics of 2 to CompareLimit finished backtests and names the
// inputs that differ.
func (s *Service) Compare(ctx context.Context, ids []int64) (*Comparison, error) {
	if len(ids) < 2 || len(ids) > CompareLimit {
		return nil, &ArgError{"ids", "compare requires 2 to 8 backtest IDs"}
	}
	seen := make(map[int64]bool, len(ids))
	for _, id := range ids {
		if id < 1 || seen[id] {
			return nil, &ArgError{"ids", "compare requires distinct positive backtest IDs"}
		}
		seen[id] = true
	}
	rows := make([]CompareRow, 0, len(ids))
	for _, id := range ids {
		task, err := s.BacktestTask(ctx, id)
		if err != nil {
			return nil, err
		}
		rows = append(rows, s.CompareRow(task))
	}
	var differences []string
	for key, value := range rows[0].Inputs {
		switch key {
		case "configFingerprint", "inputFingerprint", "binaryVersion", "displayTimezone":
			continue
		}
		for _, row := range rows[1:] {
			if !reflect.DeepEqual(value, row.Inputs[key]) {
				differences = append(differences, key)
				break
			}
		}
	}
	slices.Sort(differences)
	return &Comparison{Tasks: rows, Differences: differences, Warnings: noDataWarning(rows)}, nil
}

// CompareRow collects the inputs and metrics of one task.
func (s *Service) CompareRow(task *ormu.Task) CompareRow {
	row := CompareRow{ID: task.ID, Status: task.Status,
		Inputs: map[string]any{"strategies": task.Strats, "periods": task.Periods, "pairs": task.Pairs,
			"timeWindow": nil, "dataSource": nil, "fees": nil, "parameters": nil, "strategyVersion": nil, "separate": Separate(task),
			"configFingerprint": nil, "inputFingerprint": nil, "binaryVersion": nil, "displayTimezone": nil},
		Metrics: map[string]*float64{"orderNum": nil, "profitRate": nil, "winRate": nil, "maxDrawdown": nil,
			"steadyScore": nil, "sharpe": nil, "sortinoRatio": nil, "totFee": nil}}
	if task.StartAt > 0 && task.StopAt > 0 {
		row.Inputs["timeWindow"] = []int64{task.StartAt, task.StopAt}
	}
	if snapshot, err := s.Layout().Snapshot(task); err == nil {
		if spec, warnings, err := config.ParseStored([]byte(snapshot), "task.yml", config.EnvDisabled()); err == nil {
			cfg := spec.View()
			if len(warnings) > 0 {
				row.Inputs["configWarnings"] = warnings
			}
			row.Inputs["configFingerprint"] = ConfigFingerprint(snapshot)
			if cfg.DisplayTimezone != "" {
				row.Inputs["displayTimezone"] = cfg.DisplayTimezone
			}
			data := s.dataSource(cfg, cfg.Data["namespace"])
			row.Inputs["dataSource"] = data
			params := make([]map[string]any, 0, len(cfg.Policies))
			fees := make(map[string]any)
			if slices.ContainsFunc(cfg.Policies, func(policy *config.RunPolicyConfig) bool { return policy.IsEngine(config.EngineTimeSeries) }) {
				fees["timeSeries"] = map[string]float64{"slippageBps": cfg.BTSlippageBps, "fundingAprPct": cfg.BTFundingApr}
			}
			versions := make(map[string]string)
			for i, policy := range cfg.Policies {
				key := fmt.Sprintf("%d:%s", i, policy.Name)
				params = append(params, map[string]any{"name": policy.Name, "engine": policy.Engine, "params": policy.Params, "pairParams": policy.PairParams})
				if research, ok := policy.Factor["research"].(map[string]any); ok {
					if costs := research["costs"]; costs != nil {
						fees[key] = costs
					}
					if version, ok := research["code_revision"].(string); ok && version != "" {
						versions[key] = version
					}
				}
			}
			row.Inputs["parameters"] = params
			if len(fees) > 0 {
				row.Inputs["fees"] = fees
			}
			if len(versions) > 0 {
				row.Inputs["strategyVersion"] = versions
			}
		}
	}
	if task.Status != ormu.BtStatusDone {
		return row
	}
	row.NoData = NoDataOf(task) != nil
	dirs, err := s.Layout().ReportDirs(task)
	if err != nil {
		return row
	}
	var info struct {
		Separate, Unified bool
		BinaryVersion     string
	}
	_ = json.Unmarshal([]byte(task.Info), &info)
	if info.BinaryVersion != "" {
		row.Inputs["binaryVersion"] = info.BinaryVersion
	}
	if sourceVersion := strategySnapshotVersion(dirs); sourceVersion != "" {
		versions, _ := row.Inputs["strategyVersion"].(map[string]string)
		if versions == nil {
			versions = make(map[string]string)
		}
		versions["sourceSnapshot"] = sourceVersion
		row.Inputs["strategyVersion"] = versions
	}
	row.Inputs["inputFingerprint"] = InputFingerprint(task, row.Inputs)
	if info.Unified {
		return row
	}
	if info.Separate {
		count := float64(task.OrderNum)
		row.Metrics["orderNum"] = &count
		return row
	}
	dir := FirstDir(dirs, "detail.json")
	root, err := os.OpenRoot(dir)
	if err != nil {
		return row
	}
	defer root.Close()
	if f, err := root.Stat("assets.html"); err == nil && f.Mode().IsRegular() {
		row.HasAssets = true
	}
	if raw, err := root.ReadFile("detail.json"); err == nil {
		var metrics struct {
			OrderNum     *float64 `json:"orderNum"`
			ProfitRate   *float64 `json:"totProfitPct"`
			WinRate      *float64 `json:"winRatePct"`
			MaxDrawdown  *float64 `json:"maxDrawDownPct"`
			Sharpe       *float64 `json:"sharpeRatio"`
			Steady       *float64 `json:"steadyScore"`
			SortinoRatio *float64 `json:"sortinoRatio"`
			TotalFee     *float64 `json:"totFee"`
		}
		if json.Unmarshal(raw, &metrics) == nil {
			row.Metrics = map[string]*float64{"orderNum": metrics.OrderNum, "profitRate": metrics.ProfitRate,
				"winRate": metrics.WinRate, "maxDrawdown": metrics.MaxDrawdown, "steadyScore": metrics.Steady, "sharpe": metrics.Sharpe,
				"sortinoRatio": metrics.SortinoRatio, "totFee": metrics.TotalFee}
		}
	}
	if row.NoData {
		row.Metrics = map[string]*float64{"orderNum": row.Metrics["orderNum"], "profitRate": nil, "winRate": nil,
			"maxDrawdown": nil, "steadyScore": nil, "sharpe": nil, "sortinoRatio": nil, "totFee": nil}
	}
	return row
}

func strategySnapshotVersion(dirs []string) string {
	hash := sha256.New()
	count := 0
	for _, dir := range dirs {
		root, err := os.OpenRoot(dir)
		if err != nil {
			return ""
		}
		err = fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if path == "." {
				return nil
			}
			if !strings.HasPrefix(path, "strat_") {
				if entry.IsDir() {
					return fs.SkipDir
				}
				return nil
			}
			if !entry.Type().IsRegular() {
				return nil
			}
			file, err := root.Open(path)
			if err != nil {
				return err
			}
			defer file.Close()
			content := sha256.New()
			if _, err := io.Copy(content, file); err != nil {
				return err
			}
			fmt.Fprintf(hash, "%s\x00%x\n", path, content.Sum(nil))
			count++
			return nil
		})
		root.Close()
		if err != nil {
			return ""
		}
	}
	if count == 0 {
		return ""
	}
	return fmt.Sprintf("sha256:%x", hash.Sum(nil))
}

func (s *Service) dataSource(cfg *config.Config, namespace any) map[string]any {
	if s.DataSource == nil {
		return nil
	}
	return s.DataSource(cfg, namespace)
}

// DeltaComparison is a comparison with each metric's delta against the first task.
type DeltaComparison struct {
	*Comparison
	MetricDeltas []map[string]*float64 `json:"metric_deltas"`
}

// WithDeltas adds the metric deltas against the first task; a metric missing on either side has a nil delta.
func (c *Comparison) WithDeltas() DeltaComparison {
	deltas := make([]map[string]*float64, len(c.Tasks))
	baseline := c.Tasks[0].Metrics
	for i, row := range c.Tasks {
		deltas[i] = make(map[string]*float64, len(row.Metrics))
		for name, value := range row.Metrics {
			deltas[i][name] = nil
			if first := baseline[name]; first != nil && value != nil {
				delta := *value - *first
				deltas[i][name] = &delta
			}
		}
	}
	return DeltaComparison{c, deltas}
}

// CompareIn names the backtests to compare, in comparison order.
type CompareIn struct {
	TaskIDs []int64 `json:"task_ids" validate:"required,min=2,max=8,unique,dive,gt=0" jsonschema:"Two to eight distinct backtest IDs, in comparison order"`
}
