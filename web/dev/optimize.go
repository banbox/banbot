package dev

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/strat"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
	"gopkg.in/yaml.v3"
)

const optimizeMode = "optimize"
const optimizeMaxTrials = 10000
const optimizeResultsDir = "results"

var optimizeSamplers = []string{"bayes", "tpe", "random", "cmaes", "ipop-cmaes", "bipop-cmaes", "grid"}
var optimizeTrialID = regexp.MustCompile(`^[a-zA-Z0-9]{12}$`)
var optimizeTaskPath = regexp.MustCompile(`^(run|key)-[a-z0-9]+$`)

type OptimizeRequest struct {
	Strategy       string                        `json:"strategy,omitempty"`
	Sampler        string                        `json:"sampler,omitempty"`
	Rounds         int                           `json:"rounds,omitempty"`
	Concurrency    int                           `json:"concurrency,omitempty"`
	Picker         string                        `json:"picker,omitempty"`
	ReviewPeriod   string                        `json:"review_period,omitempty"`
	RunPeriod      string                        `json:"run_period,omitempty"`
	Parameters     map[string]opt.TrialParameter `json:"parameters,omitempty"`
	Paths          []string                      `json:"paths,omitempty"`
	Configs        map[string]string             `json:"configs,omitempty"`
	IdempotencyKey string                        `json:"idempotency_key"`
}

type optimizeLaunch struct {
	Settings opt.WorkbenchOptions `json:"settings"`
	Args     []string             `json:"args"`
	Expected int                  `json:"expected"`
}

type OptimizeTask struct {
	ID       int64   `json:"id"`
	Strategy string  `json:"strategy"`
	Status   int64   `json:"status"`
	Progress float64 `json:"progress"`
	Created  int64   `json:"created_ms"`
	Error    string  `json:"error,omitempty"`
}

type OptimizeResults struct {
	Task    OptimizeTask          `json:"task"`
	Trials  []opt.WorkbenchTrial  `json:"trials"`
	Windows []opt.WorkbenchWindow `json:"windows"`
}

func optimizeTaskView(task *ormu.Task) OptimizeTask {
	return OptimizeTask{ID: task.ID, Strategy: task.Strats, Status: task.Status,
		Progress: task.Progress, Created: task.CreateAt, Error: task.Info}
}

func (s *DevServer) regOptimizeAPI(api fiber.Router) {
	api.Get("/bt_optimize_draft", s.getBacktestOptimizeDraft)
	api.Get("/opt_options", func(c *fiber.Ctx) error {
		return c.JSON(fiber.Map{"data": fiber.Map{"samplers": optimizeSamplers, "pickers": slices.Sorted(maps.Keys(opt.MapCalcOptBest))}})
	})
	api.Post("/run_optimize", func(c *fiber.Ctx) error {
		var req struct {
			OptimizeRequest
			SourceTaskID int64 `json:"source_task_id"`
		}
		if err := c.BodyParser(&req); err != nil {
			return fiber.NewError(fiber.StatusBadRequest, "invalid optimization request")
		}
		if key := c.Get("Idempotency-Key"); key != "" {
			req.IdempotencyKey = key
		}
		if req.SourceTaskID != 0 {
			if err := s.restoreOptimizeDraft(c.UserContext(), req.SourceTaskID, &req.OptimizeRequest); err != nil {
				return err
			}
		}
		id, err := s.SubmitOptimize(c.UserContext(), req.OptimizeRequest)
		if err != nil {
			if req.SourceTaskID != 0 {
				var failure *fiber.Error
				if errors.As(err, &failure) && failure.Code < 500 {
					return fiber.NewError(failure.Code, "optimization draft failed validation")
				}
				return fiber.NewError(fiber.StatusInternalServerError, "could not submit optimization draft")
			}
			return err
		}
		return c.JSON(fiber.Map{"data": fiber.Map{"task_id": id}})
	})
	api.Get("/opt_tasks", s.listOptimizeTasks)
	api.Get("/opt_trials", func(c *fiber.Ctx) error {
		id, err := optimizeID(c.Query("id"))
		if err != nil {
			return err
		}
		results, err := s.GetOptimizeTrials(c.UserContext(), id)
		if err != nil {
			return err
		}
		return c.JSON(fiber.Map{"data": results})
	})
	api.Get("/opt_trial_detail", s.getOptimizeDetail)
	api.Get("/opt_trial_draft", devSameOrigin, s.getOptimizeTrialDraft)
	api.Post("/cancel_optimize", devSameOrigin, devCancellationRequest, func(c *fiber.Ctx) error {
		var req struct {
			ID int64 `json:"id"`
		}
		if err := c.BodyParser(&req); err != nil || req.ID <= 0 {
			return fiber.NewError(fiber.StatusBadRequest, "positive task id is required")
		}
		if _, err := s.cancelResearchTask(c.UserContext(), req.ID, optimizeMode); err != nil {
			return err
		}
		return c.JSON(fiber.Map{"data": fiber.Map{"task_id": req.ID}})
	})
	if s.Data != nil && s.Data.Storage != nil {
		s.startOptimizeScheduler()
	}
}

func optimizeID(raw string) (int64, error) {
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, fiber.NewError(fiber.StatusBadRequest, "positive task id is required")
	}
	return id, nil
}

func (s *DevServer) optimizeSpec(req OptimizeRequest) (*config.RunSpec, error) {
	paths := s.configPaths
	noDefault := false
	if len(req.Paths) != 0 || len(req.Configs) != 0 {
		paths = req.Paths
		if len(paths) == 0 {
			paths = slices.Sorted(maps.Keys(req.Configs))
		}
		dir, resolved, err := s.prepareBacktestConfigFiles(req.Configs, paths)
		if err != nil {
			return nil, fiber.NewError(fiber.StatusBadRequest, err.Error())
		}
		defer os.RemoveAll(dir)
		paths, noDefault = resolved, true
	}
	spec, err := config.LoadRunSpec(&config.CmdArgs{Configs: paths, DataDir: s.DataDir(), NoDefault: noDefault}, false)
	if err != nil {
		return nil, fiber.NewError(fiber.StatusBadRequest, err.Short())
	}
	return spec, nil
}

func prepareOptimizeLaunch(req OptimizeRequest, cfg *config.Config) (optimizeLaunch, error) {
	launch := optimizeLaunch{Settings: opt.WorkbenchOptions{Parameters: req.Parameters}}
	if req.Sampler == "" {
		req.Sampler = "bayes"
	}
	if req.Picker == "" {
		req.Picker = opt.DefCalcOptBest
	}
	if req.Rounds == 0 {
		req.Rounds = 30
	}
	if req.Concurrency == 0 {
		req.Concurrency = 1
	}
	if !slices.Contains(optimizeSamplers, req.Sampler) || opt.MapCalcOptBest[req.Picker] == nil {
		return launch, fmt.Errorf("unsupported sampler or selection objective")
	}
	if req.Rounds < 1 || req.Rounds > 500 || req.Concurrency < 1 || req.Concurrency > 4 {
		return launch, fmt.Errorf("rounds must be 1–500 and concurrency 1–4")
	}
	if cfg.TimeRange.EndMS <= cfg.TimeRange.StartMS {
		return launch, fmt.Errorf("optimization needs an increasing time range")
	}
	groups, maxGroups := 0, 0
	factories := strat.SnapshotStrategyFactories()
	for _, policy := range cfg.RunPolicy {
		if factories[policy.Name] == nil {
			return launch, fmt.Errorf("unknown strategy %q", policy.Name)
		}
		probe := policy.Clone()
		probe.PairParams = nil
		if err := strat.CheckPolicy(probe); err != nil {
			return launch, err
		}
		defs := probe.HyperParams()
		if len(defs) == 0 {
			return launch, fmt.Errorf("strategy %q has no hyperparameters", probe.Name)
		}
		_, count, err := opt.WorkbenchSpace(req.Sampler, defs, req.Parameters)
		if err != nil {
			return launch, fmt.Errorf("%s: %w", probe.Name, err)
		}
		if req.Sampler == "grid" {
			req.Rounds = count
		}
		groups++
		maxGroups++
		if policy.Dirt == "any" {
			groups += 2
			maxGroups += 3
		}
	}
	command, windows := "optimize", int64(1)
	var rollingArgs []string
	if req.ReviewPeriod != "" || req.RunPeriod != "" {
		review, err := utils2.TFToSecSafe(req.ReviewPeriod)
		run, runErr := utils2.TFToSecSafe(req.RunPeriod)
		span := (cfg.TimeRange.EndMS - cfg.TimeRange.StartMS) / 1000
		if err != nil || runErr != nil || review < 3600 || run < 3600 || int64(review) >= span {
			return launch, fmt.Errorf("rolling optimization requires review and test periods of at least 1h and room for a test window")
		}
		windows = 1 + (span-int64(review)-1)/int64(run)
		command = "bt-opt"
		rollingArgs = []string{"--review-period", req.ReviewPeriod, "--run-period", req.RunPeriod}
	}
	if int64(maxGroups)*int64(req.Rounds)*windows > optimizeMaxTrials {
		return launch, fmt.Errorf("optimization exceeds %d trials", optimizeMaxTrials)
	}
	launch.Expected = groups * req.Rounds * int(windows)
	launch.Args = append([]string{command, "--opt-rounds", strconv.Itoa(req.Rounds), "--sampler", req.Sampler,
		"--concur", strconv.Itoa(req.Concurrency), "--picker", req.Picker, "--no-default"}, rollingArgs...)
	return launch, nil
}

// SubmitOptimize supplies the same task ID to HTTP and in-process callers.
func (s *DevServer) SubmitOptimize(ctx context.Context, req OptimizeRequest) (int64, error) {
	if len(req.IdempotencyKey) > 128 {
		return 0, fiber.NewError(fiber.StatusBadRequest, "idempotency key exceeds 128 bytes")
	}
	taskPath := ""
	if req.IdempotencyKey != "" {
		taskPath = fmt.Sprintf("key-%x", sha256.Sum256([]byte(req.IdempotencyKey)))
	}
	spec, err := s.optimizeSpec(req)
	if err != nil {
		return 0, err
	}
	u := spec.Config()
	indices := make([]int, 0, len(u.RunPolicy))
	for i, policy := range u.RunPolicy {
		if req.Strategy == "" || policy.Name == req.Strategy {
			indices = append(indices, i)
		}
	}
	if len(indices) == 0 {
		return 0, fiber.NewError(fiber.StatusBadRequest, "no configured run_policy entries for this strategy")
	}
	selected := make([]*config.PolicyV2, 0, len(indices))
	for _, i := range indices {
		selected = append(selected, u.RunPolicy[i])
	}
	u.RunPolicy = selected
	cfg, cfgErr := u.TimeSeriesConfig()
	if cfgErr != nil {
		return 0, fiber.NewError(fiber.StatusBadRequest, cfgErr.Short())
	}
	if err := validateWebTimeSeriesBacktest(cfg); err != nil {
		return 0, fiber.NewError(fiber.StatusBadRequest, err.Error())
	}
	if len(cfg.Pairs) == 0 {
		return 0, fiber.NewError(fiber.StatusBadRequest, "optimization requires configured pairs")
	}
	launch, err := prepareOptimizeLaunch(req, cfg)
	if err != nil {
		return 0, fiber.NewError(fiber.StatusBadRequest, err.Error())
	}
	raw, err := spec.EffectiveYAML(false)
	if err != nil {
		return 0, err
	}
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		return 0, err
	}
	policies, ok := fields["run_policy"].([]any)
	if !ok || len(policies) <= indices[len(indices)-1] {
		return 0, fmt.Errorf("effective run_policy entries are missing")
	}
	filtered := make([]any, 0, len(indices))
	for _, i := range indices {
		filtered = append(filtered, policies[i])
	}
	fields["run_policy"] = filtered
	raw, err = yaml.Marshal(fields)
	if err != nil {
		return 0, err
	}
	return s.enqueueOptimize(ctx, cfg, taskPath, raw, launch)
}

func (s *DevServer) enqueueOptimize(ctx context.Context, cfg *config.Config, taskPath string, raw []byte, launch optimizeLaunch) (int64, error) {
	s.taskMu.Lock()
	defer s.taskMu.Unlock()
	qu, conn, err := s.Conn()
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	if taskPath != "" {
		tasks, err := qu.FindTasks(ctx, ormu.FindTasksParams{Mode: optimizeMode, Path: taskPath, Limit: 1})
		if err != nil {
			return 0, err
		}
		if len(tasks) > 0 {
			return tasks[0].ID, nil
		}
	}
	dir := filepath.Join(s.DataDir(), optimizeMode)
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
		return 0, err
	}
	if err := optimizeRealDir(dir); err != nil {
		return 0, err
	}
	var outputDir string
	var ioErr error
	if taskPath == "" {
		outputDir, ioErr = os.MkdirTemp(dir, "run-")
		taskPath = filepath.Base(outputDir)
	} else {
		outputDir = filepath.Join(dir, taskPath)
		ioErr = os.Mkdir(outputDir, 0700)
	}
	if ioErr != nil {
		return 0, ioErr
	}
	accepted := false
	defer func() {
		if !accepted {
			_ = os.RemoveAll(outputDir)
		}
	}()
	if ioErr = os.WriteFile(filepath.Join(outputDir, "config.yml"), raw, 0600); ioErr != nil {
		return 0, ioErr
	}
	if ioErr = os.Mkdir(filepath.Join(outputDir, optimizeResultsDir), 0700); ioErr != nil {
		return 0, ioErr
	}
	encoded, ioErr := json.Marshal(launch)
	if ioErr != nil {
		return 0, ioErr
	}
	task, taskErr := qu.AddTask(ctx, ormu.AddTaskParams{Mode: optimizeMode, Path: taskPath, Args: string(encoded),
		Strats: strings.Join(cfg.Strats(), ","), Periods: strings.Join(cfg.RunTimeFrames(), ","), Pairs: cfg.ShowPairs(),
		CreateAt: btime.UTCStamp(), StartAt: cfg.TimeRange.StartMS, StopAt: cfg.TimeRange.EndMS, Status: ormu.BtStatusInit})
	if taskErr != nil {
		return 0, taskErr
	}
	accepted = true
	return task.ID, nil
}

func (s *DevServer) listOptimizeTasks(c *fiber.Ctx) error {
	qu, conn, err := s.Conn()
	if err != nil {
		return err
	}
	defer conn.Close()
	tasks, err := qu.FindTasks(c.UserContext(), ormu.FindTasksParams{Mode: optimizeMode, Limit: 100})
	if err != nil {
		return err
	}
	result := make([]OptimizeTask, 0, len(tasks))
	for _, task := range tasks {
		result = append(result, optimizeTaskView(task))
	}
	return c.JSON(fiber.Map{"data": result})
}

func (s *DevServer) getOptimizeTask(ctx context.Context, id int64) (*ormu.Task, error) {
	qu, conn, err := s.Conn()
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	task, taskErr := qu.GetTask(ctx, id)
	if (taskErr != nil && errors.Is(taskErr, sql.ErrNoRows)) || (taskErr == nil && task.Mode != optimizeMode) {
		return nil, fiber.NewError(fiber.StatusNotFound, "optimization task not found")
	}
	if taskErr != nil {
		return nil, taskErr
	}
	return task, nil
}

func optimizeRealDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fiber.NewError(fiber.StatusBadRequest, "invalid optimization output directory")
	}
	return nil
}

func (s *DevServer) optimizeDir(task *ormu.Task) (string, error) {
	if !optimizeTaskPath.MatchString(task.Path) {
		return "", fiber.NewError(fiber.StatusBadRequest, "invalid optimization task path")
	}
	base := filepath.Join(s.DataDir(), optimizeMode)
	dir := filepath.Join(base, task.Path)
	for _, path := range []string{base, dir} {
		if err := optimizeRealDir(path); err != nil {
			return "", err
		}
	}
	return dir, nil
}

func (s *DevServer) optimizeSnapshot(task *ormu.Task) ([]byte, error) {
	if !optimizeTaskPath.MatchString(task.Path) {
		return nil, fiber.NewError(fiber.StatusBadRequest, "invalid optimization task path")
	}
	return readReportSnapshot(s.DataDir(), filepath.Join(optimizeMode, task.Path, "config.yml"))
}

func (s *DevServer) GetOptimizeTrials(ctx context.Context, id int64) (*OptimizeResults, error) {
	return s.getOptimizeTrials(ctx, id, false)
}

func (s *DevServer) getOptimizeTrials(ctx context.Context, id int64, includeDrafts bool) (*OptimizeResults, error) {
	task, err := s.getOptimizeTask(ctx, id)
	if err != nil {
		return nil, err
	}
	rootDir, err := s.optimizeDir(task)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), optimizeResultsDir)
	if err != nil {
		return nil, err
	}
	result := &OptimizeResults{Task: optimizeTaskView(task), Trials: []opt.WorkbenchTrial{}, Windows: []opt.WorkbenchWindow{}}
	for _, entry := range entries {
		if entry.Type().IsRegular() && strings.HasSuffix(entry.Name(), opt.TrialFileSuffix) {
			if err := readOptimizeRows(root, filepath.Join(optimizeResultsDir, entry.Name()), &result.Trials); err != nil {
				return nil, err
			}
		}
	}
	// The union evaluation (long+short together) has no parameters of its own;
	// it feeds collect-opt but is not a selectable trial.
	result.Trials = slices.DeleteFunc(result.Trials, func(t opt.WorkbenchTrial) bool { return t.Phase == "union" })
	if err := readOptimizeRows(root, filepath.Join(optimizeResultsDir, opt.WindowFile), &result.Windows); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if task.Status == ormu.BtStatusRunning {
		var launch optimizeLaunch
		if json.Unmarshal([]byte(task.Args), &launch) == nil && launch.Expected > 0 {
			result.Task.Progress = min(0.99, 0.01+0.98*float64(len(result.Trials))/float64(launch.Expected))
		}
	}
	if !includeDrafts {
		for i := range result.Trials {
			result.Trials[i].ReplayPolicy = ""
			result.Trials[i].ReplayPairs = nil
		}
	}
	return result, nil
}

func readOptimizeRows[T any](root *os.Root, name string, rows *[]T) error {
	info, err := root.Lstat(name)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("invalid optimization result file: %s", name)
	}
	file, err := root.Open(name)
	if err != nil {
		return err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	scanner.Split(func(data []byte, _ bool) (int, []byte, error) {
		if end := bytes.IndexByte(data, '\n'); end >= 0 {
			return end + 1, data[:end], nil
		}
		return 0, nil, nil // Ignore an incomplete final record while the child writes.
	})
	for scanner.Scan() {
		var row T
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			return fmt.Errorf("read %s: %w", name, err)
		}
		*rows = append(*rows, row)
	}
	return scanner.Err()
}

func (s *DevServer) getOptimizeDetail(c *fiber.Ctx) error {
	id, err := optimizeID(c.Query("id"))
	if err != nil {
		return err
	}
	out, err := s.getOptimizeDetailCore(c.UserContext(), id, c.Query("trial"))
	if err != nil {
		return err
	}
	return c.JSON(out)
}

func (s *DevServer) getOptimizeDetailCore(ctx context.Context, id int64, trial string) (fiber.Map, error) {
	if !optimizeTrialID.MatchString(trial) {
		return nil, fiber.NewError(fiber.StatusBadRequest, "invalid trial id")
	}
	task, err := s.getOptimizeTask(ctx, id)
	if err != nil {
		return nil, err
	}
	dir, err := s.optimizeDir(task)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	path := filepath.Join(optimizeResultsDir, "detail", trial+".json")
	info, err := root.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) || (err == nil && !info.Mode().IsRegular()) {
		return nil, fiber.NewError(fiber.StatusNotFound, "trial detail is unavailable")
	}
	if err != nil {
		return nil, err
	}
	data, err := root.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return fiber.Map{"data": json.RawMessage(data)}, nil
}
