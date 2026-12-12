package dev

import (
	"context"
	"database/sql"
	"errors"
	"math"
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
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/report"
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
	Path string `json:"path" validate:"required" jsonschema:"Strategy project relative Go source path"`
}

type mcpStrategyArgs struct {
	Name   string `json:"name" validate:"required" jsonschema:"Registered strategy name or factor catalog ID"`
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
	op.MCP(r, s.strategyToolOps()...)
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

type mcpTaskArgs struct {
	TaskID int64 `json:"task_id" validate:"required,gt=0" jsonschema:"Persistent task ID"`
}

// mcpPreflightIn is the editor YAML of a preflight.
type mcpPreflightIn struct{ preflightArgs }

func (in *mcpPreflightIn) Validate() error {
	return artifactErr(artifact.ValidateConfigs(in.Configs, in.Paths))
}

type mcpBacktestSubmitIn struct {
	preflightArgs
	Separate bool   `json:"separate,omitempty"`
	Key      string `json:"idempotency_key" validate:"required,max=128" jsonschema:"Caller-chosen key; replaying it with the same arguments returns the first task"`
}

func (in *mcpBacktestSubmitIn) Validate() error {
	return artifactErr(artifact.ValidateConfigs(in.Configs, in.Paths))
}

type mcpGetTaskIn struct {
	TaskID int64 `json:"task_id" validate:"required,gt=0" jsonschema:"Persistent research task ID"`
	WaitMS int64 `json:"wait_ms,omitempty" validate:"min=0,max=5000" jsonschema:"Wait up to this many milliseconds (0 to 5000) when a progress token is supplied"`
}

type mcpBacktestListIn struct {
	Strategy string `json:"strategy,omitempty" validate:"max=200"`
	Period   string `json:"period,omitempty" validate:"max=100"`
	op.PageIn
}

type mcpLogIn struct {
	mcpTaskArgs
	Query string `json:"query,omitempty" validate:"max=500" jsonschema:"Literal substring a line must contain"`
	op.PageIn
}

// mcpToolMaxBytes bounds one research tool result.
const mcpToolMaxBytes = 8 << 20

// mcpMeta describes a research MCP tool. Read tools are idempotent; so are the keyed write tools.
func mcpMeta(name, summary string, level op.Level) op.Meta {
	return op.Meta{Name: name, Summary: summary, Level: level, Idempotent: true, MaxBytes: mcpToolMaxBytes}
}

func (s *DevServer) registerMCPBacktest(r *mcp.Registry) { op.MCP(r, s.backtestToolOps()...) }

// backtestToolOps are the MCP tools that validate, queue and read backtests.
func (s *DevServer) backtestToolOps() []op.Op {
	return []op.Op{
		bind(s, mcpMeta("backtest_preflight", "Validate editor YAML and inspect local K-line coverage", op.Read),
			func(ctx context.Context, in mcpPreflightIn) (*BacktestInspection, error) {
				report, err := s.backtestPreflightInspection(ctx, &in.preflightArgs)
				if err != nil {
					if param, ok := config.AsBadParamError(err); ok {
						return nil, mcpError("preflight", "run_policy.params", param.Error())
					}
					return nil, mcpError("preflight", "configs", boundedDiagnostic(err.Error()))
				}
				report.EffectiveConfig = ""
				return report, nil
			}),
		bind(s, mcpMeta("submit_backtest", "Queue a backtest from inline YAML and return its persistent task ID", op.Run),
			func(ctx context.Context, in mcpBacktestSubmitIn) (map[string]any, error) {
				if len(in.Paths) == 0 {
					in.Paths = artifact.DefaultPaths(in.Configs)
				}
				payload := &runBacktestArgs{Configs: in.Configs, Paths: in.Paths, Separate: in.Separate}
				submission, err := newMCPSubmission("backtest", in.Key, payload)
				if err != nil {
					return nil, err
				}
				task, err := s.submitBacktest(ctx, payload, submission)
				if err != nil {
					return nil, mcpResearchTaskError(err, "submission", "configs")
				}
				setMCPTaskSource(op.SourceFrom(ctx), task)
				return s.taskViewOut(ctx, task)
			}),
		bind(s, mcpMeta("get_task", "Read a persistent task status, optionally waiting for progress notifications", op.Read),
			func(ctx context.Context, in mcpGetTaskIn) (map[string]any, error) {
				view, err := s.mcpGetTask(ctx, mcpTaskStatusArgs{TaskID: in.TaskID, WaitMS: in.WaitMS}, op.SourceFrom(ctx))
				if err != nil {
					return nil, err
				}
				out, _ := view.(map[string]any)
				return out, nil
			}),
		bind(s, withPaging(mcpMeta("list_backtests", "List backtest tasks newest first", op.Read), 100, 20),
			func(ctx context.Context, in mcpBacktestListIn) (op.Page[btTaskRow], error) {
				maxID, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[btTaskRow]{}, err
				}
				tasks, err := s.listBacktests(ctx, &backtestListArgs{Mode: "backtest", Strat: in.Strategy, Period: in.Period, MaxID: maxID, Limit: int64(in.Limit) + 1})
				if err != nil {
					return op.Page[btTaskRow]{}, err
				}
				page := op.NewPage(tasks, in.Limit, func(last btTaskRow) string {
					id, _ := last["id"].(int64)
					return op.IntCursor(id)
				})
				for _, task := range page.Items {
					omitMCPTaskInternals(task)
				}
				return page, nil
			}),
		bind(s, mcpMeta("get_backtest_summary", "Read the report summary and metrics for a backtest task", op.Read),
			func(ctx context.Context, in mcpTaskArgs) (map[string]any, error) {
				task, err := s.mcpTask(ctx, in.TaskID, op.SourceFrom(ctx), true)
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
				report, err := s.backtestSummary(ctx, &backtestTaskArgs{TaskID: in.TaskID})
				if err != nil {
					return nil, err
				}
				report["task"] = mcpTaskView(task)
				delete(report, "path")
				return report, nil
			}),
		bind(s, mcpMeta("get_backtest_orders", "Read one page of backtest orders", op.Read),
			func(ctx context.Context, in backtestOrderArgs) (map[string]any, error) {
				source := op.SourceFrom(ctx)
				if _, err := s.mcpTask(ctx, in.TaskID, source, true); err != nil {
					return nil, err
				}
				in.Page = max(1, in.Page)
				in.PageSize = int(pageLimit(int64(in.PageSize), 20, 100))
				result, err := s.backtestOrders(ctx, &in)
				if err != nil {
					return nil, err
				}
				total := result["total"].(int)
				if in.Page-1 < total/in.PageSize && in.Page*in.PageSize < total {
					source.NextCursor = in.Page + 1
				}
				return result, nil
			}),
		bind(s, withPaging(mcpMeta("search_backtest_logs", "Search a bounded page of backtest log lines with a literal substring; limit is the byte window scanned per page", op.Read), 32768, 8192),
			func(ctx context.Context, in mcpLogIn) (op.Page[string], error) {
				task, err := s.mcpTask(ctx, in.TaskID, op.SourceFrom(ctx), true)
				if err != nil {
					return op.Page[string]{}, err
				}
				before, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[string]{}, err
				}
				lines, next, err := s.searchBacktestLogs(task, in.Query, before, int64(in.Limit))
				page := op.Page[string]{Items: lines}
				if next > 0 {
					page.NextCursor = op.IntCursor(next)
				}
				return page, err
			}),
	}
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
	file, err := s.openBacktestLog(task, true)
	if err != nil {
		return nil, 0, err
	}
	if file == nil {
		return []string{}, 0, nil
	}
	defer file.Close()
	return report.SearchLog(file, query, before, limit)
}
