package dev

import (
	"bufio"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/report"
	"gopkg.in/yaml.v3"
)

const (
	artifactConfigLimit = 256 << 10
	artifactJSONLimit   = 16 << 20
	artifactEventLimit  = 256 << 20
)

type mcpArtifactBatchReceipt struct {
	BatchID string  `json:"batch_id"`
	TaskIDs []int64 `json:"task_ids"`
}

type artifactQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func readArtifactBatch(ctx context.Context, q artifactQueryer, batchID string) (mcpArtifactBatchReceipt, error) {
	receipt := mcpArtifactBatchReceipt{BatchID: batchID}
	rows, err := q.QueryContext(ctx, `SELECT id FROM task WHERE mode='backtest'
		AND CASE WHEN json_valid(info) THEN json_extract(info, '$.batchId') END = ? ORDER BY id LIMIT ?`, batchID, report.GridLimit)
	if err != nil {
		return receipt, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return receipt, err
		}
		receipt.TaskIDs = append(receipt.TaskIDs, id)
	}
	if err := rows.Err(); err != nil {
		return receipt, err
	}
	if len(receipt.TaskIDs) == 0 {
		return receipt, artifactError(mcp.CodeNotFound, "batch_id", "backtest batch was not found")
	}
	return receipt, nil
}

func (s *DevServer) mcpArtifactBatch(ctx context.Context, batchID string) (mcpArtifactBatchReceipt, error) {
	if strings.TrimSpace(batchID) == "" || len(batchID) > 128 {
		return mcpArtifactBatchReceipt{}, artifactError(mcp.CodeInvalidArgument, "batch_id", "expected a batch ID of at most 128 bytes")
	}
	_, conn, err := s.Conn()
	if err != nil {
		return mcpArtifactBatchReceipt{}, err
	}
	defer conn.Close()
	return readArtifactBatch(ctx, conn, batchID)
}

func validateArtifactRuns(runs []mcpArtifactRun) error {
	if len(runs) == 0 || len(runs) > report.GridLimit {
		return artifactError(mcp.CodeInvalidArgument, "runs", "expected between 1 and 64 runs")
	}
	total := 0
	for i := range runs {
		run := &runs[i]
		if len(run.Configs) > 16 || len(run.Paths) > 16 {
			return artifactError(mcp.CodeInvalidArgument, "configs", "expected at most 16 files and 16 paths per run")
		}
		for name, contents := range run.Configs {
			total += len(name) + len(contents)
			if len(contents) > artifactConfigLimit || len(name) > 256 || total > 1<<20 {
				return artifactError(mcp.CodeInvalidArgument, "configs", "configuration exceeds the per-file or batch size limit")
			}
		}
		if err := validateMCPConfigs(preflightArgs{Configs: run.Configs, Paths: run.Paths}); err != nil {
			return err
		}
		if len(run.Paths) == 0 {
			run.Paths = defaultConfigPaths(run.Configs)
		}
	}
	return nil
}

func (s *DevServer) submitMCPArtifactBatch(ctx context.Context, mode, key string, runs []mcpArtifactRun, grid map[string][]float64) (mcpArtifactBatchReceipt, error) {
	var receipt mcpArtifactBatchReceipt
	if err := validateArtifactRuns(runs); err != nil {
		return receipt, err
	}
	var combinations []map[string]float64
	if mode == "backtest_grid" {
		for name := range grid {
			if len(name) > 256 {
				return receipt, artifactError(mcp.CodeInvalidArgument, "grid", "parameter names may contain at most 256 bytes")
			}
		}
		var err error
		combinations, err = report.ExpandGrid(grid)
		if err != nil {
			return receipt, artifactError(mcp.CodeInvalidArgument, "grid", "expected distinct finite values and 1 to 64 combinations")
		}
	}
	submission, err := newMCPSubmission(mode, key, struct {
		Runs []mcpArtifactRun
		Grid map[string][]float64
	}{runs, grid})
	if err != nil {
		return receipt, err
	}
	_, conn, connErr := s.Conn()
	if connErr != nil {
		return receipt, connErr
	}
	defer conn.Close()
	tx, err := submission.begin(ctx, conn.DB)
	if err != nil {
		return receipt, err
	}
	defer tx.Rollback()
	previous, err := submission.lookup(ctx, tx)
	if err != nil {
		return receipt, err
	}
	if previous != nil {
		var batch report.BatchInfo
		if json.Unmarshal([]byte(previous.Info), &batch) != nil || batch.BatchID == "" {
			return receipt, artifactError(mcp.CodeInternal, "batch_id", "stored batch receipt is invalid")
		}
		receipt, err = readArtifactBatch(ctx, tx, batch.BatchID)
		if err == nil && len(receipt.TaskIDs) != batch.BatchSize {
			err = artifactError(mcp.CodeNotFound, "batch_id", "one or more tasks from the original batch were removed")
		}
		return receipt, err
	}
	batchID := rand.Text()
	var items []btSubmission
	for _, run := range runs {
		prepared, err := s.prepareMCPArtifactRun(ctx, run, combinations)
		if err != nil {
			return receipt, err
		}
		items = append(items, prepared...)
	}
	for i := range items {
		items[i].batch.BatchID = batchID
		items[i].batch.BatchSize = len(items)
	}
	tasks, err := s.commitMCPArtifactTasks(ctx, tx, submission, items)
	if err != nil {
		return receipt, err
	}
	receipt.BatchID = batchID
	for _, task := range tasks {
		receipt.TaskIDs = append(receipt.TaskIDs, task.ID)
	}
	return receipt, nil
}

func (s *DevServer) prepareMCPArtifactRun(ctx context.Context, run mcpArtifactRun, combinations []map[string]float64) ([]btSubmission, error) {
	tempDir, paths, err := s.prepareBacktestConfigFiles(run.Configs, run.Paths)
	if err != nil {
		return nil, artifactError(mcp.CodeInvalidArgument, "configs", "could not prepare inline configuration files")
	}
	defer os.RemoveAll(tempDir)
	spec, cfg, raw, err := s.loadBacktestRunSpec(paths)
	if err != nil {
		return nil, artifactError(mcp.CodeInvalidArgument, "configs", "backtest configuration failed validation")
	}
	if len(raw) > artifactConfigLimit {
		return nil, artifactError(mcp.CodeInvalidArgument, "configs", "effective configuration exceeds the size limit")
	}
	if combinations == nil {
		return []btSubmission{{spec: spec, cfg: cfg, raw: raw, separate: run.Separate}}, nil
	}
	overrideDir, err := os.MkdirTemp(tempDir, "grid-")
	if err != nil {
		return nil, err
	}
	override := filepath.Join(overrideDir, "config.yml")
	items := make([]btSubmission, 0, len(combinations))
	for _, values := range combinations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		candidate, err := report.GridYAML(raw, values)
		if err != nil {
			return nil, artifactError(mcp.CodeInvalidArgument, "grid", "grid dimensions must name distinct time-series policy parameters")
		}
		if err := os.WriteFile(override, candidate, 0600); err != nil {
			return nil, err
		}
		spec, cfg, effective, err := s.loadBacktestRunSpec([]string{override})
		if err != nil || len(effective) > artifactConfigLimit {
			return nil, artifactError(mcp.CodeInvalidArgument, "grid", "a grid candidate failed backtest configuration validation")
		}
		items = append(items, btSubmission{spec: spec, cfg: cfg, raw: effective, separate: run.Separate, batch: report.BatchInfo{BatchParams: values}})
	}
	return items, nil
}

func (s *DevServer) rerunMCPArtifact(ctx context.Context, args mcpArtifactRerunArgs, source *mcp.Source) (any, error) {
	if args.TaskID <= 0 {
		return nil, artifactError(mcp.CodeInvalidArgument, "task_id", "expected a positive task ID")
	}
	submission, err := newMCPSubmission("backtest_rerun", args.Key, args.TaskID)
	if err != nil {
		return nil, err
	}
	_, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	tx, err := submission.begin(ctx, conn.DB)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	previous, err := submission.lookup(ctx, tx)
	if err != nil {
		return nil, err
	}
	if previous != nil {
		_ = tx.Rollback()
		setMCPTaskSource(source, previous)
		return s.mcpLoadTaskView(ctx, previous)
	}
	task, err := ormu.New(tx).GetTask(ctx, args.TaskID)
	if errors.Is(err, sql.ErrNoRows) || err == nil && task.Mode != "backtest" {
		return nil, artifactError(mcp.CodeNotFound, "task_id", "backtest task was not found")
	}
	if err != nil {
		return nil, err
	}
	raw, err := s.readMCPArtifactConfig(task)
	if err != nil {
		return nil, err
	}
	items, err := s.prepareMCPArtifactRun(ctx, mcpArtifactRun{
		Configs: map[string]string{"@config.yml": string(raw)}, Paths: []string{"@config.yml"}, Separate: report.Separate(task),
	}, nil)
	if err != nil {
		return nil, err
	}
	tasks, err := s.commitMCPArtifactTasks(ctx, tx, submission, items)
	if err != nil {
		return nil, err
	}
	setMCPTaskSource(source, tasks[0])
	return s.mcpLoadTaskView(ctx, tasks[0])
}

// The receipt and every task row commit together, before workers are notified.
func (s *DevServer) commitMCPArtifactTasks(ctx context.Context, tx *sql.Tx, submission *mcpSubmission, items []btSubmission) ([]*ormu.Task, error) {
	queries := ormu.New(tx)
	dirs := make([]string, 0, len(items))
	committed := false
	defer func() {
		if !committed {
			for _, dir := range dirs {
				_ = os.RemoveAll(dir)
			}
		}
	}()
	tasks := make([]*ormu.Task, 0, len(items))
	for _, item := range items {
		dir, err := config.AllocateOutputDir(filepath.Join(s.BacktestDir(), utils.MD5(item.raw)[:10]))
		if err != nil {
			return nil, err
		}
		dirs = append(dirs, dir)
		path := filepath.Base(dir)
		if err := config.WriteConfigAtomic(filepath.Join(dir, "config.yml"), nil, item.raw); err != nil {
			return nil, err
		}
		params := ormu.AddTaskParams{
			Mode: "backtest", Path: path, Args: report.BacktestArgs(item.spec, "$backtest/"+path, item.separate),
			Config: string(item.raw), Strats: strings.Join(item.cfg.Strats(), ","),
			Periods: strings.Join(item.cfg.RunTimeFrames(), ","), Pairs: item.cfg.ShowPairs(),
			CreateAt: btime.UTCStamp(), Status: ormu.BtStatusInit,
		}
		if item.cfg.TimeRange != nil {
			params.StartAt, params.StopAt = item.cfg.TimeRange.StartMS, item.cfg.TimeRange.EndMS
		}
		if item.batch.BatchID != "" {
			info, err := json.Marshal(item.batch)
			if err != nil {
				return nil, err
			}
			params.Info = string(info)
		}
		task, err := queries.AddTask(ctx, params)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	if err := submission.finish(ctx, tx, tasks[0].ID); err != nil {
		return nil, err
	}
	committed = true
	for _, task := range tasks {
		select {
		case s.notify <- task:
		case <-s.ctx.Done():
			return tasks, nil
		}
	}
	return tasks, nil
}

// Open the task beneath the configured root, then resolve files beneath that
// task. Refuse symlinks in report paths, including links to sibling tasks.
func openArtifactDir(root *os.Root, rel string) (*os.Root, error) {
	if !filepath.IsLocal(rel) || hasParentPathComponent(rel) {
		return nil, artifactError(mcp.CodeForbidden, "task_id", "invalid report path")
	}
	path := "."
	for _, part := range strings.Split(filepath.Clean(rel), string(filepath.Separator)) {
		path = filepath.Join(path, part)
		info, err := root.Lstat(path)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, artifactError(mcp.CodeForbidden, "task_id", "invalid report directory")
		}
	}
	return root.OpenRoot(rel)
}

func (s *DevServer) openArtifactTask(task *ormu.Task) (*os.Root, string, error) {
	if hasParentPathComponent(task.Path) {
		return nil, "", artifactError(mcp.CodeForbidden, "task_id", "invalid report path")
	}
	base, err := s.taskBaseDir(task)
	if err != nil {
		return nil, "", artifactError(mcp.CodeForbidden, "task_id", "invalid report path")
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
	taskRoot, err := openArtifactDir(root, rel)
	return taskRoot, base, err
}

func (s *DevServer) artifactResultDirs(task *ormu.Task, base string) ([]string, error) {
	dirs, err := s.taskReportDirs(task)
	if err != nil {
		return nil, artifactError(mcp.CodeForbidden, "task_id", "invalid result directory")
	}
	for i := range dirs {
		dirs[i], err = filepath.Rel(base, dirs[i])
		if err != nil {
			return nil, err
		}
	}
	return dirs, nil
}

func openArtifactFile(root *os.Root, name string, maxBytes int64) (*os.File, os.FileInfo, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, nil, artifactError(mcp.CodeForbidden, "task_id", "artifact must be a regular file")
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
		return nil, nil, artifactError(mcp.CodeConflict, "task_id", "artifact changed while opening")
	case actual.Size() > maxBytes:
		file.Close()
		return nil, nil, artifactError(mcp.CodeUnavailable, "task_id", "artifact exceeds the read size limit")
	}
	return file, actual, nil
}

func readArtifactFile(root *os.Root, name string, maxBytes int64) ([]byte, error) {
	file, _, err := openArtifactFile(root, name, maxBytes)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err == nil && int64(len(raw)) > maxBytes {
		err = artifactError(mcp.CodeUnavailable, "task_id", "artifact exceeds the read size limit")
	}
	return raw, err
}

func (s *DevServer) readMCPArtifactConfig(task *ormu.Task) ([]byte, error) {
	if task.Config != "" {
		if len(task.Config) > artifactConfigLimit {
			return nil, artifactError(mcp.CodeUnavailable, "task_id", "configuration exceeds the read size limit")
		}
		return []byte(task.Config), nil
	}
	root, base, err := s.openArtifactTask(task)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	raw, err := readArtifactFile(root, "config.yml", artifactConfigLimit)
	if !errors.Is(err, os.ErrNotExist) {
		return raw, err
	}
	if task.Status == btStatusCancelled {
		return nil, err
	}
	dirs, err := s.artifactResultDirs(task, base)
	if err != nil {
		return nil, err
	}
	for _, dir := range dirs {
		if dir == "." {
			continue
		}
		sub, err := openArtifactDir(root, dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		raw, err = readArtifactFile(sub, "config.yml", artifactConfigLimit)
		sub.Close()
		if !errors.Is(err, os.ErrNotExist) {
			return raw, err
		}
	}
	return nil, artifactError(mcp.CodeNotFound, "task_id", "configuration snapshot was not recorded")
}

// Keep the research settings and redact credentials in extension values.
// Infrastructure sections can carry arbitrary credentials under custom keys.
func scrubArtifactValue(value any) any {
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
				value[key] = scrubArtifactValue(child)
			}
		}
	case []any:
		for i, child := range value {
			value[i] = scrubArtifactValue(child)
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

func (s *DevServer) mcpBacktestConfigSnapshot(ctx context.Context, id int64, source *mcp.Source) (any, error) {
	task, err := s.mcpTask(ctx, id, source, true)
	if err != nil {
		return nil, err
	}
	raw, err := s.readMCPArtifactConfig(task)
	if err != nil {
		return nil, err
	}
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil || fields == nil {
		return nil, artifactError(mcp.CodeUnavailable, "task_id", "configuration snapshot is invalid")
	}
	public := make(map[string]any)
	for _, key := range strings.Fields("config_version time_start time_end timerange pairs base_currency wallet_amounts stake_amount stake_pct run_timeframes timeframes run_policy pairlists pairmgr leverage bt_strict bt_record_signals bt_slippage_bps bt_funding_apr bt_no_kline_download") {
		if value, ok := fields[key]; ok {
			public[key] = scrubArtifactValue(value)
		}
	}
	// Markets keep their identity and instrument filter; venue options (proxy, keys, fees) stay private.
	if markets, ok := fields["markets"].(map[string]any); ok {
		safeMarkets := make(map[string]any, len(markets))
		for label, raw := range markets {
			market, _ := raw.(map[string]any)
			item := make(map[string]any)
			for _, key := range strings.Fields("profile venue data broker type asset kind quote settle") {
				if value, ok := market[key]; ok {
					item[key] = scrubArtifactValue(value)
				}
			}
			safeMarkets[label] = item
		}
		public["markets"] = safeMarkets
	}
	safe, err := yaml.Marshal(public)
	if err != nil {
		return nil, err
	}
	if len(safe) > artifactConfigLimit {
		return nil, artifactError(mcp.CodeUnavailable, "task_id", "sanitized configuration exceeds the read size limit")
	}
	return map[string]any{"task": artifactTaskView(task), "separate": report.Separate(task), "config": string(safe)}, nil
}

func artifactTaskView(task *ormu.Task) map[string]any {
	return map[string]any{"id": task.ID, "mode": task.Mode, "status": task.Status, "progress": task.Progress,
		"startAt": task.StartAt, "stopAt": task.StopAt, "createAt": task.CreateAt,
		"orderNum": task.OrderNum, "profitRate": task.ProfitRate, "winRate": task.WinRate,
		"maxDrawdown": task.MaxDrawdown, "sharpe": task.Sharpe}
}

func artifactReady(task *ormu.Task, allowFailed bool) error {
	switch task.Status {
	case ormu.BtStatusInit, ormu.BtStatusRunning:
		return artifactError(mcp.CodeInProgress, "task_id", "backtest artifacts are still being produced")
	case ormu.BtStatusDone:
		return nil
	case ormu.BtStatusFail:
		if allowFailed {
			return nil
		}
	}
	return artifactError(mcp.CodeNotFound, "task_id", "backtest has no published artifact")
}

func openArtifactRun(root *os.Root) (*os.Root, *report.Unified, error) {
	for _, dir := range []string{".", "run"} {
		sub, err := openArtifactDir(root, dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		raw, err := readArtifactFile(sub, "run.json", artifactJSONLimit)
		if err != nil {
			sub.Close()
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, nil, err
		}
		run, err := report.DecodeUnified(raw)
		if err != nil {
			sub.Close()
			return nil, nil, artifactError(mcp.CodeUnavailable, "task_id", "unified backtest report is invalid")
		}
		return sub, run, nil
	}
	return nil, nil, os.ErrNotExist
}

func (s *DevServer) mcpBacktestReportSnapshot(ctx context.Context, id int64, result int, source *mcp.Source) (any, error) {
	if result < 0 {
		return nil, artifactError(mcp.CodeInvalidArgument, "result", "expected a nonnegative result index")
	}
	task, err := s.mcpTask(ctx, id, source, true)
	if err != nil {
		return nil, err
	}
	if err := artifactReady(task, true); err != nil {
		return nil, err
	}
	root, base, err := s.openArtifactTask(task)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	view := map[string]any{"task": artifactTaskView(task), "result": result}
	runDir, run, err := openArtifactRun(root)
	if err == nil {
		runDir.Close()
		if result >= len(run.Results) {
			return nil, artifactError(mcp.CodeNotFound, "result", "unified backtest result was not found")
		}
		row := run.Results[result]
		view["unified"] = map[string]any{"Version": run.Version, "Status": run.Status, "ResultCount": len(run.Results),
			"Results": []any{map[string]any{"Engine": row.Engine, "StrategyID": row.StrategyID, "ManifestID": row.ManifestID,
				"Decisions": row.Decisions, "Executions": row.Executions, "Fills": row.Fills, "TargetsAccepted": row.TargetsAccepted,
				"Skipped": row.Skipped, "Incomplete": row.Incomplete, "Unresolved": row.Unresolved, "Liquidated": row.Liquidated}}}
		return view, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	dirs, err := s.artifactResultDirs(task, base)
	if err != nil {
		return nil, err
	}
	if result >= len(dirs) {
		return nil, artifactError(mcp.CodeNotFound, "result", "backtest result was not found")
	}
	sub, err := openArtifactDir(root, dirs[result])
	if err != nil {
		return nil, err
	}
	defer sub.Close()
	raw, err := readArtifactFile(sub, "detail.json", artifactJSONLimit)
	if err != nil {
		return nil, err
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return nil, artifactError(mcp.CodeUnavailable, "task_id", "backtest report is invalid")
	}
	metrics := make(map[string]any)
	for _, key := range strings.Fields("startMS endMS createMS orderNum barNum maxOpenOrders minReal maxReal maxDrawDownPct showDrawDownPct maxDrawDownVal showDrawDownVal maxFundOccup maxOccupForPair delistExits gapExits gapExitPnlShare delistExitPnlShare totProfit totCost totFee totProfitPct winRatePct finBalance finWithdraw totalInvest sharpeRatio sortinoRatio ulcerIndex ulcerPerformanceIndex calcDiff stability hitSlTp liquidated liquidated_at_ms") {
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
	view["detail"] = metrics
	return view, nil
}

func (s *DevServer) mcpBacktestOrderLifecycle(ctx context.Context, args mcpArtifactOrderArgs, source *mcp.Source) (any, error) {
	if args.OrderID <= 0 || args.Result < 0 || args.Offset < 0 {
		return nil, artifactError(mcp.CodeInvalidArgument, "order_id,result,offset", "expected a positive order ID and nonnegative result and offset")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	task, err := s.mcpTask(ctx, args.TaskID, source, true)
	if err != nil {
		return nil, err
	}
	if err := artifactReady(task, false); err != nil {
		return nil, err
	}
	root, base, err := s.openArtifactTask(task)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	dirs, err := s.artifactResultDirs(task, base)
	if err != nil {
		return nil, err
	}
	if args.Result >= len(dirs) {
		return nil, artifactError(mcp.CodeNotFound, "result", "backtest result was not found")
	}
	sub, err := openArtifactDir(root, dirs[args.Result])
	if err != nil {
		return nil, err
	}
	defer sub.Close()
	detail, err := sub.Lstat("detail.json")
	if err != nil {
		return nil, err
	}
	file, info, err := openArtifactFile(sub, opt.BacktestLifecycleFile, artifactEventLimit)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if !detail.Mode().IsRegular() || info.ModTime().Before(detail.ModTime()) {
		return nil, artifactError(mcp.CodeNotFound, "order_id", "matching order lifecycle was not published")
	}
	const pageSize = 128
	events := make([]opt.BacktestLifecycleEvent, 0, pageSize)
	scanner := bufio.NewScanner(io.LimitReader(file, info.Size()))
	matches := 0
	more := false
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var event opt.BacktestLifecycleEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			return nil, artifactError(mcp.CodeUnavailable, "order_id", "order lifecycle artifact is invalid")
		}
		if event.OrderID != args.OrderID {
			continue
		}
		matches++
		if matches <= args.Offset {
			continue
		}
		if len(events) == pageSize {
			source.NextCursor = matches - 1
			more = true
			break
		}
		events = append(events, event)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if matches == 0 {
		return nil, artifactError(mcp.CodeNotFound, "order_id", "order lifecycle events were not recorded")
	}
	return map[string]any{"events": events, "truncated": more}, nil
}

func (s *DevServer) mcpBacktestFactorTimeline(ctx context.Context, args mcpArtifactFactorArgs, source *mcp.Source) (any, error) {
	if args.Result < 0 || args.Offset < 0 || args.Line < 0 {
		return nil, artifactError(mcp.CodeInvalidArgument, "result,offset,line", "expected nonnegative values")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	task, err := s.mcpTask(ctx, args.TaskID, source, true)
	if err != nil {
		return nil, err
	}
	if err := artifactReady(task, true); err != nil {
		return nil, err
	}
	root, _, err := s.openArtifactTask(task)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	sub, run, err := openArtifactRun(root)
	if err != nil {
		return nil, err
	}
	defer sub.Close()
	if args.Result >= len(run.Results) || run.Results[args.Result].Engine != config.EngineFactor {
		return nil, artifactError(mcp.CodeNotFound, "result", "factor result was not found")
	}
	file, info, err := openArtifactFile(sub, "events.jsonl", artifactEventLimit)
	if errors.Is(err, os.ErrNotExist) {
		return report.FactorTimeline{Decisions: []report.FactorDecision{}, Partial: true}, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	result := run.Results[args.Result]
	sharedPanel := slices.ContainsFunc(run.Results, func(other runner.Result) bool {
		return other.Engine == config.EngineFactor && other.Manifest.FactorPlanHash != result.Manifest.FactorPlanHash
	})
	timeline, err := report.ReadFactorTimeline(ctx, io.NewSectionReader(file, 0, info.Size()), result, args.Offset, args.Line, sharedPanel)
	if err != nil {
		return nil, err
	}
	if timeline.More {
		source.NextCursor = args.Offset + len(timeline.Decisions)
	}
	if args.Line > 0 && len(timeline.Decision) == 0 {
		return nil, artifactError(mcp.CodeNotFound, "line", "factor decision was not found")
	}
	// Resolved configuration is covered by the separate sanitized snapshot.
	timeline.Partial = timeline.Partial || run.Status == "incomplete"
	return timeline, nil
}
