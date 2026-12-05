package dev

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
	"gopkg.in/yaml.v3"
)

const (
	btStatusCancelled = ormu.BtStatusFail + 1
	btCancelGrace     = 3 * time.Second
	btGridLimit       = 64
	btCompareLimit    = 8
)

var errBacktestNotQueued = errors.New("backtest is no longer queued")

func (s *DevServer) regBtExtAPI(api fiber.Router) {
	api.Get("/backtest_snapshot", s.getBacktestSnapshot)
	api.Post("/cancel_backtest", devSameOrigin, devCancellationRequest, s.handleCancelBacktest)
	api.Post("/rerun_backtest", devSameOrigin, s.handleRerunBacktest)
	api.Post("/run_backtest_grid", s.handleRunBacktestGrid)
	api.Get("/backtest_batch", s.getBacktestBatch)
	api.Get("/compare_metrics", s.getCompareMetrics)
	api.Get("/compare_backtest_results", s.getBacktestDeterminism)
	api.Get("/bt_benchmark", s.getBacktestBenchmark)
	api.Get("/bt_research_curve", s.getResearchCurve)
	api.Post("/bt_data_draft", devSameOrigin, s.getDataBacktestDraft)
}

type btTaskID struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"gt=0"`
}

func getBacktestTask(ctx context.Context, qu *ormu.Queries, id int64) (*ormu.Task, error) {
	task, err := qu.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && task.Mode != "backtest") {
		return nil, fiber.NewError(fiber.StatusNotFound, "backtest task not found")
	}
	return task, err
}

func (s *DevServer) handleCancelBacktest(c *fiber.Ctx) error {
	var args btTaskID
	if err := base.VerifyArg(c, &args, base.ArgBody); err != nil {
		return err
	}
	if err := s.cancelBacktest(c.UserContext(), args.TaskID); err != nil {
		return err
	}
	return c.JSON(fiber.Map{"data": fiber.Map{"id": args.TaskID, "status": btStatusCancelled}})
}

func (s *DevServer) cancelBacktest(ctx context.Context, id int64) error {
	_, err := s.cancelResearchTask(ctx, id, "backtest")
	return err
}

type btBatchInfo struct {
	BatchID     string             `json:"batchId,omitempty"`
	BatchSize   int                `json:"batchSize,omitempty"`
	BatchParams map[string]float64 `json:"batchParams,omitempty"`
}

func withBtBatch(task *ormu.Task, info string) string {
	var batch btBatchInfo
	if json.Unmarshal([]byte(task.Info), &batch) != nil || batch.BatchID == "" {
		return info
	}
	fields := make(map[string]json.RawMessage)
	if info != "" && (json.Unmarshal([]byte(info), &fields) != nil || fields == nil) {
		encoded, _ := json.Marshal(info)
		fields = map[string]json.RawMessage{"info": encoded}
	}
	for key, value := range map[string]any{"batchId": batch.BatchID, "batchSize": batch.BatchSize, "batchParams": batch.BatchParams} {
		fields[key], _ = json.Marshal(value)
	}
	raw, _ := json.Marshal(fields)
	return string(raw)
}

func (s *DevServer) backtestSnapshot(task *ormu.Task) (string, error) {
	if task.Config != "" {
		if len(task.Config) > reportSnapshotLimit {
			return "", errInvalidReportSnapshot
		}
		return task.Config, nil
	}
	dirs, err := s.taskReportDirs(task)
	if err != nil {
		return "", err
	}
	dir, err := s.taskBaseDir(task)
	if err != nil {
		return "", err
	}
	root, err := filepath.Abs(s.DataDir())
	if err != nil {
		return "", err
	}
	for _, candidate := range append([]string{dir}, dirs...) {
		rel, relErr := filepath.Rel(root, candidate)
		if relErr != nil {
			return "", relErr
		}
		raw, readErr := readReportSnapshot(root, filepath.Join(rel, "config.yml"))
		if !os.IsNotExist(readErr) {
			return string(raw), readErr
		}
	}
	return "", fiber.NewError(fiber.StatusNotFound, "backtest config snapshot not found")
}

func (s *DevServer) getBacktestSnapshot(c *fiber.Ctx) error {
	var args btTaskID
	if err := base.VerifyArg(c, &args, base.ArgQuery); err != nil {
		return err
	}
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return connErr
	}
	defer conn.Close()
	task, err := getBacktestTask(c.UserContext(), qu, args.TaskID)
	if err != nil {
		return err
	}
	data := fiber.Map{"id": task.ID, "status": task.Status, "progress": task.Progress, "separate": btSeparate(task)}
	if c.QueryBool("config") {
		snapshot, err := s.backtestSnapshot(task)
		if err != nil {
			return err
		}
		data["config"] = snapshot
	}
	return c.JSON(fiber.Map{"data": data})
}

func btSeparate(task *ormu.Task) bool {
	var info struct{ Separate bool }
	_ = json.Unmarshal([]byte(task.Info), &info)
	return info.Separate || slices.Contains(strings.Fields(task.Args), "-separate")
}

// Preserve the recorded flags, changing only the output and config destinations.
func btRerunArgs(original, newPath, fallback string) (string, error) {
	if original == "" {
		return fallback, nil
	}
	args := strings.Split(original, " ")
	output, input := false, false
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-out", "-config":
			if i+1 >= len(args) || !strings.HasPrefix(args[i+1], "$backtest/") {
				return "", fmt.Errorf("invalid recorded backtest %s path", args[i])
			}
			if args[i] == "-out" && !output {
				suffix := ""
				if strings.HasSuffix(args[i+1], "/run") && strings.Contains(fallback, "-out "+newPath+"/run ") {
					suffix = "/run"
				}
				args[i+1], output = newPath+suffix, true
			} else if args[i] == "-config" && !input {
				args[i+1], input = newPath+"/config.yml", true
			} else {
				return "", fmt.Errorf("duplicate recorded backtest flag %s", args[i])
			}
			i++
		}
	}
	if !output || !input {
		return "", errors.New("recorded backtest is missing -out or -config")
	}
	return strings.Join(args, " "), nil
}

type btSubmission struct {
	spec     *config.RunSpec
	cfg      *config.Config
	raw      []byte
	separate bool
	original string
	batch    btBatchInfo
}

func (s *DevServer) handleRerunBacktest(c *fiber.Ctx) error {
	var args btTaskID
	if err := base.VerifyArg(c, &args, base.ArgBody); err != nil {
		return err
	}
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return connErr
	}
	task, err := getBacktestTask(c.UserContext(), qu, args.TaskID)
	conn.Close()
	if err != nil {
		return err
	}
	snapshot, err := s.backtestSnapshot(task)
	if err != nil {
		return err
	}
	tempDir, err := os.MkdirTemp("", "banbot-web-rerun-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tempDir)
	path := filepath.Join(tempDir, "config.yml")
	if err := os.WriteFile(path, []byte(snapshot), 0600); err != nil {
		return err
	}
	spec, cfg, _, err := s.loadBacktestRunSpec([]string{path})
	if err != nil {
		return fiber.NewError(fiber.StatusBadRequest, err.Error())
	}
	tasks, err := s.submitBtTasks(c.UserContext(), []btSubmission{{spec: spec, cfg: cfg, raw: []byte(snapshot), separate: btSeparate(task), original: task.Args}})
	if err != nil {
		return err
	}
	return c.JSON(fiber.Map{"data": fiber.Map{"id": tasks[0].ID, "path": tasks[0].Path}})
}

func (s *DevServer) submitBtTasks(ctx context.Context, submissions []btSubmission) ([]*ormu.Task, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	params := make([]ormu.AddTaskParams, 0, len(submissions))
	var reserved []string
	committed := false
	defer func() {
		if !committed {
			for _, path := range reserved {
				_ = os.RemoveAll(path)
			}
		}
	}()
	for _, item := range submissions {
		root := s.BacktestDir()
		absPath, err := config.AllocateOutputDir(filepath.Join(root, utils.MD5(item.raw)[:10]))
		if err != nil {
			return nil, err
		}
		reserved = append(reserved, absPath)
		path := filepath.Base(absPath)
		btPath := "$backtest/" + path
		args, err := btRerunArgs(item.original, btPath, webBacktestArgs(item.spec, btPath, item.separate))
		if err != nil {
			return nil, err
		}
		if err := config.WriteConfigAtomic(filepath.Join(absPath, "config.yml"), nil, item.raw); err != nil {
			return nil, err
		}
		p := ormu.AddTaskParams{Mode: "backtest", Path: path, Args: args, Config: string(item.raw),
			Strats: strings.Join(item.cfg.Strats(), ","), Periods: strings.Join(item.cfg.RunTimeFrames(), ","),
			Pairs: item.cfg.ShowPairs(), CreateAt: btime.UTCStamp(), Status: ormu.BtStatusInit}
		if item.cfg.TimeRange != nil {
			p.StartAt, p.StopAt = item.cfg.TimeRange.StartMS, item.cfg.TimeRange.EndMS
		}
		if item.batch.BatchID != "" {
			info, err := json.Marshal(item.batch)
			if err != nil {
				return nil, err
			}
			p.Info = string(info)
		}
		params = append(params, p)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	tasks := make([]*ormu.Task, 0, len(params))
	txQueries := qu.WithTx(tx)
	for _, p := range params {
		task, err := txQueries.AddTask(ctx, p)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	if err := tx.Commit(); err != nil {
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

func expandBtGrid(dimensions map[string][]float64) ([]map[string]float64, error) {
	if len(dimensions) == 0 || len(dimensions) > btGridLimit {
		return nil, fmt.Errorf("grid must define 1 to %d parameter dimensions", btGridLimit)
	}
	keys := make([]string, 0, len(dimensions))
	size := 1
	for key, values := range dimensions {
		if strings.TrimSpace(key) != key || key == "" || len(values) == 0 {
			return nil, fmt.Errorf("grid parameter %q requires a name and values", key)
		}
		if len(values) > btGridLimit/size {
			return nil, fmt.Errorf("grid exceeds %d combinations", btGridLimit)
		}
		seen := make(map[float64]bool, len(values))
		for _, value := range values {
			if math.IsNaN(value) || math.IsInf(value, 0) || seen[value] {
				return nil, fmt.Errorf("grid parameter %q requires distinct finite values", key)
			}
			seen[value] = true
		}
		keys = append(keys, key)
		size *= len(values)
	}
	slices.Sort(keys)
	rows := make([]map[string]float64, size)
	for i := range rows {
		rows[i] = make(map[string]float64, len(keys))
		index := i
		for _, key := range keys {
			values := dimensions[key]
			rows[i][key] = values[index%len(values)]
			index /= len(values)
		}
	}
	return rows, nil
}

func btGridYAML(raw []byte, values map[string]float64) ([]byte, error) {
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	policies, _ := fields["run_policy"].([]any)
	seen := make(map[string]bool, len(values))
	for field, value := range values {
		policyIndex, name := 0, field
		if strings.HasPrefix(field, "run_policy.") {
			parts := strings.SplitN(field, ".", 4)
			if len(parts) != 4 || parts[2] != "params" {
				return nil, fmt.Errorf("invalid policy parameter %q", field)
			}
			var err error
			policyIndex, err = strconv.Atoi(parts[1])
			if err != nil || policyIndex < 0 {
				return nil, fmt.Errorf("invalid policy index in %q", field)
			}
			name = parts[3]
		} else if len(policies) != 1 {
			return nil, fmt.Errorf("%q must identify a policy as run_policy.<index>.params.<name>", field)
		}
		if name == "" || policyIndex >= len(policies) {
			return nil, fmt.Errorf("invalid policy parameter %q", field)
		}
		policy, _ := policies[policyIndex].(map[string]any)
		if policy == nil || policy["engine"] == config.EngineFactor {
			return nil, fmt.Errorf("%q must select a time-series policy", field)
		}
		key := strconv.Itoa(policyIndex) + ":" + name
		if seen[key] {
			return nil, fmt.Errorf("duplicate grid parameter %q", field)
		}
		seen[key] = true
		params, _ := policy["params"].(map[string]any)
		if params == nil {
			params = make(map[string]any)
			policy["params"] = params
		}
		params[name] = value
	}
	return yaml.Marshal(fields)
}

func (s *DevServer) handleRunBacktestGrid(c *fiber.Ctx) error {
	var args struct {
		Configs  map[string]string     `json:"configs" validate:"required"`
		Paths    []string              `json:"paths"`
		Separate bool                  `json:"separate"`
		Grid     map[string][]*float64 `json:"grid" validate:"required"`
	}
	if err := base.VerifyArg(c, &args, base.ArgBody); err != nil {
		return err
	}
	dimensions := make(map[string][]float64, len(args.Grid))
	for name, values := range args.Grid {
		numbers := make([]float64, len(values))
		for i, value := range values {
			if value == nil {
				return fiber.NewError(fiber.StatusBadRequest, fmt.Sprintf("grid parameter %q requires numeric values", name))
			}
			numbers[i] = *value
		}
		dimensions[name] = numbers
	}
	rows, err := expandBtGrid(dimensions)
	if err != nil {
		return fiber.NewError(fiber.StatusBadRequest, err.Error())
	}
	resolved, err := s.draftSecrets.resolve(c, args.Configs, args.Paths)
	if err != nil {
		return err
	}
	tempDir, paths, err := s.prepareBacktestConfigFiles(args.Configs, args.Paths)
	if err != nil {
		if resolved {
			return backtestDraftSubmitError(err)
		}
		return fiber.NewError(fiber.StatusBadRequest, err.Error())
	}
	defer os.RemoveAll(tempDir)
	_, _, raw, err := s.loadBacktestRunSpec(paths)
	if err != nil {
		if resolved {
			return backtestDraftSubmitError(err)
		}
		return fiber.NewError(fiber.StatusBadRequest, err.Error())
	}
	overridePath := filepath.Join(tempDir, "grid.yml")
	batchID := rand.Text()
	submissions := make([]btSubmission, 0, len(rows))
	for i, row := range rows {
		candidate, err := btGridYAML(raw, row)
		if err != nil {
			return fiber.NewError(fiber.StatusBadRequest, err.Error())
		}
		if err := os.WriteFile(overridePath, candidate, 0600); err != nil {
			return err
		}
		spec, cfg, effective, err := s.loadBacktestRunSpec([]string{overridePath})
		if err != nil {
			if resolved {
				return backtestDraftSubmitError(err)
			}
			return fiber.NewError(fiber.StatusBadRequest, fmt.Sprintf("grid combination %d: %v", i+1, err))
		}
		submissions = append(submissions, btSubmission{spec: spec, cfg: cfg, raw: effective, separate: args.Separate,
			batch: btBatchInfo{BatchID: batchID, BatchSize: len(rows), BatchParams: row}})
	}
	tasks, err := s.submitBtTasks(c.UserContext(), submissions)
	if err != nil {
		return err
	}
	ids := make([]int64, len(tasks))
	for i, task := range tasks {
		ids[i] = task.ID
	}
	return c.JSON(fiber.Map{"data": fiber.Map{"batchId": batchID, "ids": ids}})
}

func (s *DevServer) getBacktestBatch(c *fiber.Ctx) error {
	batchID := c.Query("batch_id")
	if batchID == "" {
		return fiber.NewError(fiber.StatusBadRequest, "batch_id is required")
	}
	_, conn, connErr := s.Conn()
	if connErr != nil {
		return connErr
	}
	defer conn.Close()
	rows, err := conn.QueryContext(c.UserContext(), `SELECT id FROM task WHERE mode='backtest'
		AND CASE WHEN json_valid(info) THEN json_extract(info, '$.batchId') END = ? ORDER BY id LIMIT ?`, batchID, btGridLimit)
	if err != nil {
		return err
	}
	defer rows.Close()
	ids := make([]int64, 0)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return c.JSON(fiber.Map{"data": ids})
}

type btCompareRow struct {
	ID        int64               `json:"id"`
	Status    int64               `json:"status"`
	Inputs    map[string]any      `json:"inputs"`
	Metrics   map[string]*float64 `json:"metrics"`
	HasAssets bool                `json:"hasAssets"`
}

type btComparison struct {
	Tasks       []btCompareRow `json:"tasks"`
	Differences []string       `json:"differences"`
}

func (s *DevServer) getCompareMetrics(c *fiber.Ctx) error {
	parts := strings.Split(c.Query("ids"), ",")
	if len(parts) < 2 || len(parts) > btCompareLimit {
		return fiber.NewError(fiber.StatusBadRequest, "compare requires 2 to 8 backtest IDs")
	}
	ids := make([]int64, len(parts))
	for i, part := range parts {
		id, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64)
		if err != nil {
			return fiber.NewError(fiber.StatusBadRequest, "compare requires distinct positive backtest IDs")
		}
		ids[i] = id
	}
	comparison, err := s.compareBacktests(c.UserContext(), ids)
	if err != nil {
		return err
	}
	return c.JSON(fiber.Map{"data": comparison})
}

func (s *DevServer) compareBacktests(ctx context.Context, ids []int64) (*btComparison, error) {
	if len(ids) < 2 || len(ids) > btCompareLimit {
		return nil, fiber.NewError(fiber.StatusBadRequest, "compare requires 2 to 8 backtest IDs")
	}
	seen := make(map[int64]bool, len(ids))
	for _, id := range ids {
		if id < 1 || seen[id] {
			return nil, fiber.NewError(fiber.StatusBadRequest, "compare requires distinct positive backtest IDs")
		}
		seen[id] = true
	}
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	rows := make([]btCompareRow, 0, len(ids))
	for _, id := range ids {
		task, err := getBacktestTask(ctx, qu, id)
		if err != nil {
			return nil, err
		}
		rows = append(rows, s.btCompareRow(task))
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
	return &btComparison{Tasks: rows, Differences: differences}, nil
}

func (s *DevServer) btCompareRow(task *ormu.Task) btCompareRow {
	row := btCompareRow{ID: task.ID, Status: task.Status,
		Inputs: map[string]any{"strategies": task.Strats, "periods": task.Periods, "pairs": task.Pairs,
			"timeWindow": nil, "dataSource": nil, "fees": nil, "parameters": nil, "strategyVersion": nil, "separate": btSeparate(task),
			"configFingerprint": nil, "inputFingerprint": nil, "binaryVersion": nil, "displayTimezone": nil},
		Metrics: map[string]*float64{"orderNum": nil, "profitRate": nil, "winRate": nil, "maxDrawdown": nil,
			"sharpe": nil, "sortinoRatio": nil, "totFee": nil}}
	if task.StartAt > 0 && task.StopAt > 0 {
		row.Inputs["timeWindow"] = []int64{task.StartAt, task.StopAt}
	}
	if snapshot, err := s.backtestSnapshot(task); err == nil {
		if cfg, err := config.ParseUnifiedYAML([]byte(snapshot), "task.yml"); err == nil {
			row.Inputs["configFingerprint"] = researchConfigFingerprint(snapshot)
			if cfg.Root.DisplayTimezone != "" {
				row.Inputs["displayTimezone"] = cfg.Root.DisplayTimezone
			}
			data := map[string]any{"market": cfg.Root.MarketType, "namespace": cfg.Data["namespace"]}
			if cfg.Root.Exchange != nil {
				data["exchange"] = cfg.Root.Exchange.Name
			}
			row.Inputs["dataSource"] = data
			params := make([]map[string]any, 0, len(cfg.RunPolicy))
			fees := make(map[string]any)
			if slices.ContainsFunc(cfg.RunPolicy, func(policy *config.PolicyV2) bool { return policy.Engine == config.EngineTimeSeries }) {
				fees["timeSeries"] = map[string]float64{"slippageBps": cfg.Root.BTSlippageBps, "fundingAprPct": cfg.Root.BTFundingApr}
			}
			versions := make(map[string]string)
			for i, policy := range cfg.RunPolicy {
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
	dirs, err := s.taskReportDirs(task)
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
	if sourceVersion := btStrategySnapshotVersion(dirs); sourceVersion != "" {
		versions, _ := row.Inputs["strategyVersion"].(map[string]string)
		if versions == nil {
			versions = make(map[string]string)
		}
		versions["sourceSnapshot"] = sourceVersion
		row.Inputs["strategyVersion"] = versions
	}
	row.Inputs["inputFingerprint"] = researchInputFingerprint(task, row.Inputs)
	if info.Unified {
		return row
	}
	if info.Separate {
		count := float64(task.OrderNum)
		row.Metrics["orderNum"] = &count
		return row
	}
	dir := firstReportDir(dirs, "detail.json")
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
			SortinoRatio *float64 `json:"sortinoRatio"`
			TotalFee     *float64 `json:"totFee"`
		}
		if json.Unmarshal(raw, &metrics) == nil {
			row.Metrics = map[string]*float64{"orderNum": metrics.OrderNum, "profitRate": metrics.ProfitRate,
				"winRate": metrics.WinRate, "maxDrawdown": metrics.MaxDrawdown, "sharpe": metrics.Sharpe,
				"sortinoRatio": metrics.SortinoRatio, "totFee": metrics.TotalFee}
		}
	}
	return row
}

func btStrategySnapshotVersion(dirs []string) string {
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
