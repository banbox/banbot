package dev

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/kb"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

func (s *DevServer) MCPRegistry() *mcp.Registry {
	location := time.Local
	if s.Data != nil && s.Data.Clock != nil {
		location = s.Data.Clock.DisplayLocation()
	}
	r := mcp.NewRegistry(core.Version, location.String())
	r.SetServerName(mcp.ServerResearch)
	s.registerMCPStrategy(r)
	s.registerMCPBacktest(r)
	s.registerMCPResearchTasks(r)
	s.registerMCPTaskCenter(r)
	op.MCP(r, s.btOps()...)
	s.registerMCPData(r)
	s.registerArtifactTools(r)
	registerMCPKnowledge(r)
	s.registerMCPResources(r)
	registerMCPSkills(r)
	registerMCPStrategyResearch(r)
	s.registerResearchWorkflow(r)
	s.registerMCPScript(r)
	s.registerMCPCoverage(r)
	r.LabelDescriptions("[research]")
	return r
}

type mcpPathArgs struct {
	Path string `json:"path" jsonschema:"Strategy project relative Go source path"`
}

type mcpStrategyArgs struct {
	Name   string `json:"name" jsonschema:"Registered strategy name or factor catalog ID"`
	Engine string `json:"engine,omitempty" jsonschema:"Optional engine: time_series or factor"`
}

type mcpSaveArgs struct {
	mcpPathArgs
	Content string `json:"content"`
	Digest  string `json:"digest"`
}

var mcpBuildTarget = regexp.MustCompile(`^[a-z0-9]+$`)

func mcpError(stage, field, reason string) error {
	return &mcp.ToolError{Stage: stage, Field: field, Reason: reason}
}

func (s *DevServer) mcpProjectPath(path string, source bool) (string, error) {
	fail := func() (string, error) {
		return "", mcpError("validation", "path", "expected a path inside the strategy project")
	}
	if path == "" || filepath.IsAbs(path) || strings.HasPrefix(path, "@") ||
		strings.HasPrefix(path, "$") || hasParentPathComponent(path) {
		return fail()
	}
	if source && filepath.Ext(path) != ".go" {
		return "", mcpError("validation", "path", "expected a Go source file")
	}
	root, err := s.getRootDir()
	if err != nil {
		return fail()
	}
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return fail()
	}
	resolved, err := s.parsePath(path)
	if err != nil {
		return fail()
	}
	realPath, err := filepath.EvalSymlinks(resolved)
	if !source && os.IsNotExist(err) {
		dir, dirErr := filepath.EvalSymlinks(filepath.Dir(resolved))
		if dirErr == nil && !utils.Exists(resolved) {
			// An absent output may be created, but a dangling symlink may not.
			if _, statErr := os.Lstat(resolved); os.IsNotExist(statErr) {
				realPath, err = filepath.Join(dir, filepath.Base(resolved)), nil
			}
		}
	}
	if err != nil || !pathWithin(realPath, realRoot) {
		return fail()
	}
	if source {
		info, err := os.Stat(realPath)
		if err != nil || !info.Mode().IsRegular() || filepath.Ext(realPath) != ".go" {
			return fail()
		}
	}
	relative, err := filepath.Rel(realRoot, realPath)
	if err != nil {
		return fail()
	}
	if strings.HasPrefix(relative, "@") || strings.HasPrefix(relative, "$") {
		// The shared editor reads these prefixes as data-directory aliases.
		relative = "." + string(filepath.Separator) + relative
	}
	return relative, nil
}

func (s *DevServer) registerMCPStrategy(r *mcp.Registry) {
	mcp.Register(r, "list_strategies", "List registered strategies and Go source paths", mcp.Read,
		func(ctx context.Context, _ struct{}, _ *mcp.Source) (any, error) {
			sources, err := s.strategyTree()
			if err != nil {
				return nil, err
			}
			names, err := availableStrategies(ctx)
			if err != nil {
				return nil, err
			}
			if len(names) == 1 && names[0] == "" {
				names = []string{}
			}
			return struct {
				strategyCatalogData
				TimeSeries []string   `json:"time_series"`
				Sources    []FileNode `json:"sources"`
			}{strategyCatalog(), names, slices.DeleteFunc(sources, func(node FileNode) bool {
				return filepath.Ext(node.Path) != ".go"
			})}, nil
		})
	mcp.Register(r, "get_strategy_source", "Read Go strategy source and its current revision digest", mcp.Read,
		func(_ context.Context, args mcpPathArgs, _ *mcp.Source) (any, error) {
			path, err := s.mcpProjectPath(args.Path, true)
			if err != nil {
				return nil, err
			}
			return s.readEditorText(path)
		})
	mcp.Register(r, "get_strategy_params", "Inspect declared strategy parameters and factor definition metadata", mcp.Read,
		func(_ context.Context, args mcpStrategyArgs, _ *mcp.Source) (any, error) {
			return strategyParams(args)
		})
	mcp.Register(r, "save_strategy_source", "Save an existing Go source file using its current digest", mcp.Edit,
		func(_ context.Context, args mcpSaveArgs, _ *mcp.Source) (any, error) {
			path, err := s.mcpProjectPath(args.Path, true)
			if err != nil {
				return nil, err
			}
			result, err := s.writeEditorText(&editorSaveArgs{Path: path, Content: args.Content, Digest: args.Digest})
			if failure, ok := err.(*editorError); ok {
				code := mcp.CodeInvalidArgument
				if failure.status == http.StatusConflict {
					code = mcp.CodeConflict
				}
				return nil, &mcp.ToolError{Stage: "save", Field: "digest", Reason: failure.message, Code: code}
			}
			return result, err
		})
	mcp.Register(r, "build", "Build the strategy project using the Web build service", mcp.Edit,
		func(ctx context.Context, args editorBuildArgs, _ *mcp.Source) (any, error) {
			for field, target := range map[string]string{"os": args.OS, "arch": args.Arch} {
				if target != "" && !mcpBuildTarget.MatchString(target) {
					return nil, mcpError("validation", field, "expected a Go build target name")
				}
			}
			if args.Path != "" {
				// Validate the final output name that the build service will use.
				if args.OS == "windows" && !strings.HasSuffix(args.Path, ".exe") {
					args.Path += ".exe"
				}
				path, err := s.mcpProjectPath(args.Path, false)
				if err != nil {
					return nil, err
				}
				if args.OS == "windows" && !strings.HasSuffix(path, ".exe") {
					return nil, mcpError("validation", "path", "expected a Windows build output ending in .exe")
				}
				args.Path = path
			}
			result, err := s.buildStrategy(ctx, &args)
			if failure, ok := err.(*editorError); ok && failure.status == http.StatusBadRequest {
				return nil, &mcp.ToolError{Stage: "build", Reason: failure.message, Code: mcp.CodeInProgress, Retryable: true, RetryAfterMS: 1000}
			}
			return result, err
		})
}

func strategyParams(args mcpStrategyArgs) (result any, err error) {
	name := args.Name
	factory, ok := strat.GetStrategyFactory(name)
	switch args.Engine {
	case config.EngineFactor, "":
		if args.Engine == config.EngineFactor || !ok || strings.HasPrefix(name, "factor:") {
			factorName := strings.TrimPrefix(name, "factor:")
			if name == "MomentumVol" {
				factorName = "momentum-vol"
			}
			if metadata, found := runner.DescribeDefinition(factorName); found {
				return metadata, nil
			}
			return nil, mcpError("lookup", "name", "strategy is not registered")
		}
	case config.EngineTimeSeries:
	default:
		return nil, mcpError("validation", "engine", "expected time_series or factor")
	}
	if !ok {
		return nil, mcpError("lookup", "name", "time-series strategy is not registered")
	}
	defer func() {
		if recover() != nil {
			result, err = nil, mcpError("inspection", "name", "strategy could not declare parameters without a run configuration")
		}
	}()
	policy := &config.RunPolicyConfig{Name: name}
	factory(policy)
	params := policy.HyperParams()
	slices.SortFunc(params, func(a, b *core.Param) int { return strings.Compare(a.Name, b.Name) })
	resultParams := make([]map[string]any, 0, len(params))
	for _, param := range params {
		kind, minValue, maxValue := "number", param.Min, param.Max
		if param.IsInt {
			kind, minValue, maxValue = "integer", math.Ceil(param.Min), math.Floor(param.Max)
		}
		resultParams = append(resultParams, map[string]any{"name": param.Name, "type": kind, "default": param.Mean, "minimum": minValue, "maximum": maxValue})
	}
	return map[string]any{"name": name, "parameters": resultParams}, nil
}

type mcpBacktestSubmitArgs struct {
	preflightArgs
	Separate bool   `json:"separate,omitempty"`
	Key      string `json:"idempotency_key"`
}

type mcpTaskArgs struct {
	TaskID int64 `json:"task_id"`
}

type mcpBacktestListArgs struct {
	Strategy string `json:"strategy,omitempty"`
	Period   string `json:"period,omitempty"`
	BeforeID int64  `json:"before_id,omitempty"`
	Limit    int64  `json:"limit,omitempty"`
}

type mcpLogArgs struct {
	mcpTaskArgs
	Query  string `json:"query,omitempty"`
	Before int64  `json:"before,omitempty"`
	Limit  int64  `json:"limit_bytes,omitempty"`
}

func (s *DevServer) registerMCPBacktest(r *mcp.Registry) {
	op.RegisterTool(r, "backtest_preflight", "Validate editor YAML and inspect local K-line coverage", mcp.Read,
		func(ctx context.Context, args preflightArgs, _ *mcp.Source) (any, error) {
			if err := validateMCPConfigs(args); err != nil {
				return nil, err
			}
			report, err := s.backtestPreflightInspection(ctx, &args)
			if err != nil {
				field := "configs"
				if param, ok := config.AsBadParamError(err); ok {
					field = "run_policy.params"
					return nil, mcpError("preflight", field, param.Error())
				}
				return nil, mcpError("preflight", field, boundedDiagnostic(err.Error()))
			}
			report.EffectiveConfig = ""
			return report, nil
		})
	op.RegisterTool(r, "submit_backtest", "Queue a backtest from inline YAML and return its persistent task ID", mcp.Run,
		func(ctx context.Context, args mcpBacktestSubmitArgs, source *mcp.Source) (any, error) {
			if err := validateMCPConfigs(args.preflightArgs); err != nil {
				return nil, err
			}
			if len(args.Paths) == 0 {
				args.Paths = defaultConfigPaths(args.Configs)
			}
			payload := &runBacktestArgs{Configs: args.Configs, Paths: args.Paths, Separate: args.Separate}
			submission, err := newMCPSubmission("backtest", args.Key, payload)
			if err != nil {
				return nil, err
			}
			task, err := s.submitBacktest(ctx, payload, submission)
			if err != nil {
				return nil, mcpResearchTaskError(err, "submission", "configs")
			}
			setMCPTaskSource(source, task)
			return s.mcpLoadTaskView(ctx, task)
		})
	op.RegisterTool(r, "get_task", "Read a persistent task status, optionally waiting for progress notifications", mcp.Read, s.mcpGetTask)
	op.RegisterTool(r, "list_backtests", "List backtest tasks newest first", mcp.Read,
		func(ctx context.Context, args mcpBacktestListArgs, source *mcp.Source) (any, error) {
			limit := pageLimit(args.Limit, 20, 100)
			tasks, err := s.listBacktests(ctx, &backtestListArgs{Mode: "backtest", Strat: args.Strategy, Period: args.Period, MaxID: args.BeforeID, Limit: limit + 1})
			if err != nil {
				return nil, err
			}
			if int64(len(tasks)) > limit {
				tasks = tasks[:limit]
				source.NextCursor = tasks[len(tasks)-1]["id"]
			}
			for _, task := range tasks {
				omitMCPTaskInternals(task)
			}
			return tasks, nil
		})
	op.RegisterTool(r, "get_backtest_summary", "Read the report summary and metrics for a backtest task", mcp.Read,
		func(ctx context.Context, args mcpTaskArgs, source *mcp.Source) (any, error) {
			task, err := s.mcpTask(ctx, args.TaskID, source, true)
			if err != nil {
				return nil, err
			}
			if task.Status != ormu.BtStatusDone {
				stage, terminal := mcpTaskLifecycle(task.Status)
				if !terminal && stage != "unknown" {
					return nil, &mcp.ToolError{Code: mcp.CodeInProgress, Stage: "report", Field: "task_id", Reason: "the backtest is still in progress", Retryable: true, RetryAfterMS: 1000}
				}
				return nil, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "report", Field: "task_id", Reason: "the backtest has no completed report"}
			}
			report, err := s.backtestSummary(ctx, &backtestTaskArgs{TaskID: args.TaskID})
			if err != nil {
				return nil, err
			}
			report["task"] = mcpTaskView(task)
			delete(report, "path")
			return report, nil
		})
	op.RegisterTool(r, "get_backtest_orders", "Read one page of backtest orders", mcp.Read,
		func(ctx context.Context, args backtestOrderArgs, source *mcp.Source) (any, error) {
			if _, err := s.mcpTask(ctx, args.TaskID, source, true); err != nil {
				return nil, err
			}
			args.Page = max(1, args.Page)
			args.PageSize = int(pageLimit(int64(args.PageSize), 20, 100))
			result, err := s.backtestOrders(ctx, &args)
			if err != nil {
				return nil, err
			}
			total := result["total"].(int)
			if args.Page-1 < total/args.PageSize && args.Page*args.PageSize < total {
				source.NextCursor = args.Page + 1
			}
			return result, nil
		})
	op.RegisterTool(r, "get_backtest_signals", "Read a bounded page of backtest signals and fills. Continue with next_cursor even on an empty page", mcp.Read,
		func(ctx context.Context, args backtestSignalArgs, source *mcp.Source) (any, error) {
			task, err := s.mcpTask(ctx, args.TaskID, source, true)
			if err != nil {
				return nil, err
			}
			page, err := s.backtestSignals(ctx, task, args)
			var invalid *backtestSignalArgError
			if errors.As(err, &invalid) {
				return nil, mcpError("validation", invalid.field, invalid.message)
			}
			if err != nil {
				return nil, err
			}
			if page.NextCursor != "" {
				source.NextCursor = page.NextCursor
			}
			return page, nil
		})
	op.RegisterTool(r, "search_backtest_logs", "Search a bounded page of backtest log lines with a literal substring", mcp.Read,
		func(ctx context.Context, args mcpLogArgs, source *mcp.Source) (any, error) {
			task, err := s.mcpTask(ctx, args.TaskID, source, true)
			if err != nil {
				return nil, err
			}
			lines, before, err := s.searchBacktestLogs(task, args.Query, args.Before, pageLimit(args.Limit, 8192, 32768))
			if before > 0 {
				source.NextCursor = before
			}
			return lines, err
		})
}

func validateMCPConfigs(args preflightArgs) error {
	if len(args.Configs) == 0 {
		return mcpError("validation", "configs", "provide inline YAML keyed by a project-relative filename")
	}
	for path, contents := range args.Configs {
		ext := filepath.Ext(path)
		if filepath.IsAbs(path) || hasParentPathComponent(path) || (ext != ".yml" && ext != ".yaml") {
			return mcpError("validation", "configs", "use relative YAML filenames within the project")
		}
		if strings.TrimSpace(contents) == "" {
			return mcpError("validation", "configs", "inline configuration contents cannot be empty")
		}
	}
	for _, path := range args.Paths {
		if strings.TrimSpace(args.Configs[path]) == "" {
			return mcpError("validation", "paths", "every path must name a nonempty inline configuration")
		}
	}
	return nil
}

func (s *DevServer) mcpTask(ctx context.Context, id int64, source *mcp.Source, backtestOnly bool) (*ormu.Task, error) {
	if id <= 0 {
		return nil, mcpError("validation", "task_id", "expected a positive task ID")
	}
	source.TaskID = &id
	qu, conn, err := s.Conn()
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	task, lookupErr := qu.GetTask(ctx, id)
	if errors.Is(lookupErr, sql.ErrNoRows) || lookupErr == nil &&
		(task.Mode != "backtest" && (backtestOnly || (task.Mode != mcpDownloadMode && task.Mode != optimizeMode))) {
		return nil, mcpError("lookup", "task_id", "research task was not found")
	}
	if lookupErr != nil {
		return nil, lookupErr
	}
	setMCPTaskSource(source, task)
	return task, nil
}

func setMCPTaskSource(source *mcp.Source, task *ormu.Task) {
	source.TaskID = &task.ID
	if task.StartAt > 0 {
		source.StartMS = &task.StartAt
	}
	if task.StopAt > 0 {
		source.EndMS = &task.StopAt
	}
}

func mcpTaskView(task *ormu.Task) map[string]any {
	result := task.ToMap()
	appendBacktestMetadata(task, result)
	omitMCPTaskInternals(result)
	return result
}

func omitMCPTaskInternals(task map[string]any) {
	for _, name := range []string{"args", "config", "info", "reportPaths"} {
		delete(task, name)
	}
}

func boundedDiagnostic(message string) string {
	line, _, _ := strings.Cut(message, "\n")
	return string([]rune(line)[:min(240, len([]rune(line)))])
}

func pageLimit(value, fallback, maximum int64) int64 {
	if value <= 0 {
		return fallback
	}
	return min(value, maximum)
}

func registerMCPKnowledge(r *mcp.Registry) {
	type kbArgs struct {
		Lang  string   `json:"lang,omitempty"`
		Names []string `json:"names,omitempty"`
	}
	mcp.Register(r, "get_kb", "Read embedded strategy knowledge for ts, factor, statarb, or script", mcp.Read,
		func(_ context.Context, args kbArgs, _ *mcp.Source) (any, error) {
			if args.Lang == "" {
				args.Lang = "en"
			}
			if len(args.Names) == 0 {
				return kb.Names(), nil
			}
			text, err := kb.GetKB(args.Lang, args.Names...)
			if err != nil {
				return nil, mcpError("lookup", "names", boundedDiagnostic(err.Error()))
			}
			return text, nil
		})
	mcp.Register(r, "get_config_schema", "Describe inline backtest YAML fields using the current configuration types", mcp.Read,
		func(_ context.Context, _ struct{}, _ *mcp.Source) (any, error) { return mcpConfigSchema(), nil })
}

func (s *DevServer) searchBacktestLogs(task *ormu.Task, query string, before, limit int64) ([]string, int64, error) {
	if before < 0 {
		return nil, 0, mcpError("validation", "before", "expected a nonnegative byte cursor")
	}
	file, err := s.openBacktestLog(task, true)
	if err != nil {
		return nil, 0, err
	}
	lines := make([]string, 0)
	if file == nil {
		return lines, 0, nil
	}
	defer file.Close()
	if before == 0 {
		before = -1
	}
	contents, next, err := utils.ReadFileObjRange(file, -limit, before)
	if err != nil {
		return nil, 0, fmt.Errorf("read backtest log: %w", err)
	}
	for _, line := range strings.Split(strings.TrimRight(string(contents), "\n"), "\n") {
		if line != "" && strings.Contains(line, query) {
			lines = append(lines, line)
		}
	}
	return lines, next, nil
}
