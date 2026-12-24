package artifact

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/opt"
	optreport "github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/report"
	"gopkg.in/yaml.v3"
)

// OpenDir opens rel beneath root, refusing symlinks and non-directories on the way, including links to
// sibling tasks.
func OpenDir(root *os.Root, rel string) (*os.Root, error) {
	if !filepath.IsLocal(rel) || HasParentComponent(rel) {
		return nil, fail(Forbidden, "task_id", "invalid report path")
	}
	path := "."
	for _, part := range strings.Split(filepath.Clean(rel), string(filepath.Separator)) {
		path = filepath.Join(path, part)
		info, err := root.Lstat(path)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, fail(Forbidden, "task_id", "invalid report directory")
		}
	}
	return root.OpenRoot(rel)
}

// OpenFile opens a regular file no larger than maxBytes and verifies it is the file that was inspected.
func OpenFile(root *os.Root, name string, maxBytes int64) (*os.File, os.FileInfo, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, nil, fail(Forbidden, "task_id", "artifact must be a regular file")
	}
	file, err := root.Open(name)
	if err != nil {
		return nil, nil, err
	}
	actual, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, nil, err
	}
	switch {
	case !os.SameFile(info, actual):
		file.Close()
		return nil, nil, fail(Conflict, "task_id", "artifact changed while opening")
	case actual.Size() > maxBytes:
		file.Close()
		return nil, nil, fail(Unavailable, "task_id", "artifact exceeds the read size limit")
	}
	return file, actual, nil
}

// ReadFile reads a whole regular file of at most maxBytes.
func ReadFile(root *os.Root, name string, maxBytes int64) ([]byte, error) {
	file, _, err := OpenFile(root, name, maxBytes)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err == nil && int64(len(raw)) > maxBytes {
		err = fail(Unavailable, "task_id", "artifact exceeds the read size limit")
	}
	return raw, err
}

// OpenTask opens the task's report directory as a root that cannot escape it, and returns its path.
func (s *Store) OpenTask(task *ormu.Task) (*os.Root, string, error) {
	if HasParentComponent(task.Path) {
		return nil, "", fail(Forbidden, "task_id", "invalid report path")
	}
	base, err := s.TaskDir(task)
	if err != nil {
		return nil, "", fail(Forbidden, "task_id", "invalid report path")
	}
	backtest, err := filepath.Abs(s.BacktestDir())
	if err != nil {
		return nil, "", err
	}
	rel, err := filepath.Rel(backtest, base)
	if err != nil {
		return nil, "", err
	}
	root, err := os.OpenRoot(backtest)
	if err != nil {
		return nil, "", err
	}
	defer root.Close()
	taskRoot, err := OpenDir(root, rel)
	return taskRoot, base, err
}

// ResultDirs lists the report directories of a task relative to base.
func (s *Store) ResultDirs(task *ormu.Task, base string) ([]string, error) {
	dirs, err := s.ReportDirs(task)
	if err != nil {
		return nil, fail(Forbidden, "task_id", "invalid result directory")
	}
	for i := range dirs {
		dirs[i], err = filepath.Rel(base, dirs[i])
		if err != nil {
			return nil, err
		}
	}
	return dirs, nil
}

// Ready checks that the task finished and published its artifacts. allowFailed also accepts a failed run.
func Ready(task *ormu.Task, allowFailed bool) error {
	switch task.Status {
	case ormu.BtStatusInit, ormu.BtStatusRunning:
		return fail(InProgress, "task_id", "backtest artifacts are still being produced")
	case ormu.BtStatusDone:
		return nil
	case ormu.BtStatusFail:
		if allowFailed {
			return nil
		}
	}
	return fail(NotFound, "task_id", "backtest has no published artifact")
}

// ReadConfig returns the saved configuration of a task: the stored snapshot, else the config.yml beside
// its reports.
func (s *Store) ReadConfig(task *ormu.Task) ([]byte, error) {
	if task.Config != "" {
		if len(task.Config) > ConfigLimit {
			return nil, fail(Unavailable, "task_id", "configuration exceeds the read size limit")
		}
		return []byte(task.Config), nil
	}
	root, base, err := s.OpenTask(task)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	raw, err := ReadFile(root, "config.yml", ConfigLimit)
	if !errors.Is(err, os.ErrNotExist) {
		return raw, err
	}
	if task.Status == cancelledStatus {
		return nil, err
	}
	dirs, err := s.ResultDirs(task, base)
	if err != nil {
		return nil, err
	}
	for _, dir := range dirs {
		if dir == "." {
			continue
		}
		sub, err := OpenDir(root, dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		raw, err = ReadFile(sub, "config.yml", ConfigLimit)
		sub.Close()
		if !errors.Is(err, os.ErrNotExist) {
			return raw, err
		}
	}
	return nil, fail(NotFound, "task_id", "configuration snapshot was not recorded")
}

// cancelledStatus is the task status of a user-cancelled run (see web/workspace/task.StatusCancelled).
const cancelledStatus = ormu.BtStatusFail + 1

// scrub keeps research settings and redacts credentials, absolute paths and data-directory aliases in
// extension values. Infrastructure sections can carry arbitrary credentials under custom keys.
func scrub(value any) any {
	switch value := value.(type) {
	case map[string]any:
		for key, child := range value {
			name := strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(key, "_", ""), "-", ""))
			switch {
			case strings.Contains(name, "secret"), strings.Contains(name, "password"), strings.Contains(name, "passwd"),
				strings.Contains(name, "token"), strings.Contains(name, "credential"), strings.Contains(name, "apikey"),
				strings.Contains(name, "privatekey"), strings.Contains(name, "accesskey"), strings.HasPrefix(name, "pwd"),
				name == "authorization", name == "dsn":
				value[key] = "<redacted>"
			default:
				value[key] = scrub(child)
			}
		}
	case []any:
		for i, child := range value {
			value[i] = scrub(child)
		}
	case map[any]any:
		return "<redacted>"
	case string:
		if uri, err := url.Parse(value); strings.Contains(value, "://") && (err != nil || uri.User != nil || uri.RawQuery != "" || uri.Fragment != "") {
			return "<redacted>"
		}
		if filepath.IsAbs(value) || strings.HasPrefix(value, "$") || strings.HasPrefix(value, "@") {
			return "<redacted>"
		}
	}
	return value
}

// PublicConfig reduces an effective configuration to the research settings that are safe to show.
func PublicConfig(raw []byte) (string, error) {
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil || fields == nil {
		return "", fail(Unavailable, "task_id", "configuration snapshot is invalid")
	}
	public := make(map[string]any)
	for _, key := range strings.Fields("config_version time_start time_end timerange pairs base_currency wallet_amounts stake_amount stake_pct run_timeframes timeframes run_policy pairlists pairmgr leverage bt_strict bt_record_signals bt_slippage_bps bt_funding_apr bt_no_kline_download") {
		if value, ok := fields[key]; ok {
			public[key] = scrub(value)
		}
	}
	// Markets keep their identity and instrument filter; venue options (proxy, keys, fees) stay private.
	if markets, ok := fields["markets"].(map[string]any); ok {
		safe := make(map[string]any, len(markets))
		for label, raw := range markets {
			market, _ := raw.(map[string]any)
			item := make(map[string]any)
			for _, key := range strings.Fields("profile venue data broker type asset kind quote settle") {
				if value, ok := market[key]; ok {
					item[key] = scrub(value)
				}
			}
			safe[label] = item
		}
		public["markets"] = safe
	}
	out, err := yaml.Marshal(public)
	if err != nil {
		return "", err
	}
	if len(out) > ConfigLimit {
		return "", fail(Unavailable, "task_id", "sanitized configuration exceeds the read size limit")
	}
	return string(out), nil
}

// ConfigView is the sanitized configuration of a backtest.
type ConfigView struct {
	Task     map[string]any `json:"task"`
	Separate bool           `json:"separate"`
	Config   string         `json:"config"`
}

// ConfigSnapshot reads and sanitizes the configuration of a task.
func (s *Store) ConfigSnapshot(task *ormu.Task) (ConfigView, error) {
	raw, err := s.ReadConfig(task)
	if err != nil {
		return ConfigView{}, err
	}
	text, err := PublicConfig(raw)
	if err != nil {
		return ConfigView{}, err
	}
	return ConfigView{Task: TaskView(task), Separate: report.Separate(task), Config: text}, nil
}

// TaskView is the metric subset of a task that artifact views carry.
func TaskView(task *ormu.Task) map[string]any {
	return map[string]any{"id": task.ID, "mode": task.Mode, "status": task.Status, "progress": task.Progress,
		"startAt": task.StartAt, "stopAt": task.StopAt, "createAt": task.CreateAt,
		"orderNum": task.OrderNum, "profitRate": task.ProfitRate, "winRate": task.WinRate,
		"maxDrawdown": task.MaxDrawdown, "sharpe": task.Sharpe}
}

// openRun opens the directory holding run.json, either the task root or its run subdirectory.
func openRun(root *os.Root) (*os.Root, *report.Unified, error) {
	for _, dir := range []string{".", "run"} {
		sub, err := OpenDir(root, dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		raw, err := ReadFile(sub, "run.json", JSONLimit)
		if err != nil {
			sub.Close()
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, nil, err
		}
		report, err := report.DecodeUnified(raw)
		if err != nil {
			sub.Close()
			return nil, nil, fail(Unavailable, "task_id", "unified backtest report is invalid")
		}
		return sub, report, nil
	}
	return nil, nil, os.ErrNotExist
}

// ReportView is the sanitized metrics of one backtest report.
type ReportView struct {
	Task    map[string]any `json:"task"`
	Result  int            `json:"result"`
	Unified map[string]any `json:"unified,omitempty"`
	Detail  map[string]any `json:"detail,omitempty"`
	// Warnings are the report's distortion warnings; RunCard is run_card.json as written (robustness figures).
	Warnings json.RawMessage `json:"warnings,omitempty"`
	RunCard  json.RawMessage `json:"run_card,omitempty"`
	// NoData is true when the run processed no candle: the metrics are not a result, NoDataReason says why.
	NoData       bool              `json:"no_data,omitempty"`
	NoDataReason *optreport.NoData `json:"no_data_reason,omitempty"`
	RunFacts     *report.RunFacts  `json:"run_facts,omitempty"`
}

// ReportSnapshot reads the sanitized metrics of result index `result` of a finished or failed task.
func (s *Store) ReportSnapshot(task *ormu.Task, result int) (ReportView, error) {
	view := ReportView{Task: TaskView(task), Result: result, RunFacts: report.RunFactsOf(task)}
	if result < 0 {
		return view, fail(Invalid, "result", "expected a nonnegative result index")
	}
	if err := Ready(task, true); err != nil {
		return view, err
	}
	root, base, err := s.OpenTask(task)
	if err != nil {
		return view, err
	}
	defer root.Close()
	runDir, run, err := openRun(root)
	if err == nil {
		runDir.Close()
		if result >= len(run.Results) {
			return view, fail(NotFound, "result", "unified backtest result was not found")
		}
		row := run.Results[result]
		view.Unified = map[string]any{"Version": run.Version, "Status": run.Status, "ResultCount": len(run.Results),
			"Results": []any{map[string]any{"Engine": row.Engine, "StrategyID": row.StrategyID, "ManifestID": row.ManifestID,
				"Decisions": row.Decisions, "Executions": row.Executions, "Fills": row.Fills, "TargetsAccepted": row.TargetsAccepted,
				"Skipped": row.Skipped, "Incomplete": row.Incomplete, "Unresolved": row.Unresolved, "Liquidated": row.Liquidated}}}
		return view, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return view, err
	}
	dirs, err := s.ResultDirs(task, base)
	if err != nil {
		return view, err
	}
	if result >= len(dirs) {
		return view, fail(NotFound, "result", "backtest result was not found")
	}
	sub, err := OpenDir(root, dirs[result])
	if err != nil {
		return view, err
	}
	defer sub.Close()
	raw, err := ReadFile(sub, "detail.json", JSONLimit)
	if err != nil {
		return view, err
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return view, fail(Unavailable, "task_id", "backtest report is invalid")
	}
	metrics := make(map[string]any)
	for _, key := range strings.Fields("startMS endMS createMS orderNum barNum maxOpenOrders minReal maxReal maxDrawDownPct showDrawDownPct maxDrawDownVal showDrawDownVal maxFundOccup maxOccupForPair delistExits gapExits gapExitPnlShare delistExitPnlShare totProfit totCost totFee totProfitPct winRatePct finBalance finWithdraw totalInvest sharpeRatio sortinoRatio steadyScore ulcerIndex ulcerPerformanceIndex calcDiff stability hitSlTp liquidated liquidated_at_ms") {
		if raw, ok := fields[key]; ok {
			var value any
			if json.Unmarshal(raw, &value) == nil {
				switch value.(type) {
				case nil, bool, float64:
					metrics[key] = value
				}
			}
		}
	}
	view.Detail = metrics
	if bars, ok := metrics["barNum"].(float64); ok && bars == 0 && task.Status == ormu.BtStatusDone {
		startMS, _ := metrics["startMS"].(float64)
		endMS, _ := metrics["endMS"].(float64)
		view.NoData, view.NoDataReason = true, report.NewNoData(task, int64(startMS), int64(endMS))
	}
	view.Warnings = fields["distortionWarnings"]
	if card, err := ReadFile(sub, optreport.RunCardFile, ConfigLimit); err == nil && json.Valid(card) {
		view.RunCard = card
	}
	return view, nil
}

// OrderEvents reads up to limit lifecycle events of one order after the first offset events. more reports
// that further events exist.
func (s *Store) OrderEvents(ctx context.Context, task *ormu.Task, result int, orderID int64, offset, limit int) (events []opt.BacktestLifecycleEvent, more bool, err error) {
	if orderID <= 0 || result < 0 || offset < 0 {
		return nil, false, fail(Invalid, "order_id,result,offset", "expected a positive order ID and nonnegative result and offset")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := Ready(task, false); err != nil {
		return nil, false, err
	}
	root, base, err := s.OpenTask(task)
	if err != nil {
		return nil, false, err
	}
	defer root.Close()
	dirs, err := s.ResultDirs(task, base)
	if err != nil {
		return nil, false, err
	}
	if result >= len(dirs) {
		return nil, false, fail(NotFound, "result", "backtest result was not found")
	}
	sub, err := OpenDir(root, dirs[result])
	if err != nil {
		return nil, false, err
	}
	defer sub.Close()
	detail, err := sub.Lstat("detail.json")
	if err != nil {
		return nil, false, err
	}
	file, info, err := OpenFile(sub, opt.BacktestLifecycleFile, EventLimit)
	if err != nil {
		return nil, false, err
	}
	defer file.Close()
	if !detail.Mode().IsRegular() || info.ModTime().Before(detail.ModTime()) {
		return nil, false, fail(NotFound, "order_id", "matching order lifecycle was not published")
	}
	events = make([]opt.BacktestLifecycleEvent, 0, limit)
	scanner := bufio.NewScanner(io.LimitReader(file, info.Size()))
	matches := 0
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		var event opt.BacktestLifecycleEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			return nil, false, fail(Unavailable, "order_id", "order lifecycle artifact is invalid")
		}
		if event.OrderID != orderID {
			continue
		}
		matches++
		if matches <= offset {
			continue
		}
		if len(events) == limit {
			more = true
			break
		}
		events = append(events, event)
	}
	if err := scanner.Err(); err != nil {
		return nil, false, err
	}
	if matches == 0 {
		return nil, false, fail(NotFound, "order_id", "order lifecycle events were not recorded")
	}
	return events, more, nil
}

// FactorEvents is an opened factor event stream of one result.
type FactorEvents struct {
	// Events is the events.jsonl stream; nil when the run published none.
	Events io.ReadSeeker
	// Result is the selected factor result of run.json.
	Result runner.Result
	// SharedPanel reports that other factor plans share the run, so panel rows are ambiguous.
	SharedPanel bool
	// Incomplete reports that run.json is marked incomplete.
	Incomplete bool
	closers    []io.Closer
}

// Close releases the directory and file handles.
func (f *FactorEvents) Close() {
	for _, c := range f.closers {
		_ = c.Close()
	}
}

// OpenFactorEvents opens the event stream of a factor result of a finished or failed task.
func (s *Store) OpenFactorEvents(task *ormu.Task, result int) (*FactorEvents, error) {
	if result < 0 {
		return nil, fail(Invalid, "result", "expected a nonnegative result index")
	}
	if err := Ready(task, true); err != nil {
		return nil, err
	}
	root, _, err := s.OpenTask(task)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	sub, run, err := openRun(root)
	if err != nil {
		return nil, err
	}
	if result >= len(run.Results) || run.Results[result].Engine != config.EngineFactor {
		sub.Close()
		return nil, fail(NotFound, "result", "factor result was not found")
	}
	events := &FactorEvents{Result: run.Results[result], Incomplete: run.Status == "incomplete", closers: []io.Closer{sub}}
	events.SharedPanel = slices.ContainsFunc(run.Results, func(other runner.Result) bool {
		return other.Engine == config.EngineFactor && other.Manifest.FactorPlanHash != events.Result.Manifest.FactorPlanHash
	})
	file, info, err := OpenFile(sub, "events.jsonl", EventLimit)
	if errors.Is(err, os.ErrNotExist) {
		return events, nil
	}
	if err != nil {
		events.Close()
		return nil, err
	}
	events.closers = append(events.closers, file)
	events.Events = io.NewSectionReader(file, 0, info.Size())
	return events, nil
}

// FactorTimeline reads the factor decisions of one result from offset on; line selects one decision
// whose evidence is attached. A result without recorded events is an empty partial timeline.
func (s *Store) FactorTimeline(ctx context.Context, task *ormu.Task, result, offset, line int) (report.FactorTimeline, error) {
	events, err := s.OpenFactorEvents(task, result)
	if err != nil {
		return report.FactorTimeline{}, err
	}
	defer events.Close()
	if events.Events == nil {
		return report.FactorTimeline{Decisions: []report.FactorDecision{}, Partial: true}, nil
	}
	tl, err := report.ReadFactorTimeline(ctx, events.Events, events.Result, offset, line, events.SharedPanel)
	if err != nil {
		return report.FactorTimeline{}, err
	}
	if line > 0 && len(tl.Decision) == 0 {
		return report.FactorTimeline{}, fail(NotFound, "line", "factor decision was not found")
	}
	// Resolved configuration is covered by the separate sanitized snapshot.
	tl.Partial = tl.Partial || events.Incomplete
	return tl, nil
}
