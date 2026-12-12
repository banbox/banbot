package dev

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/opt/repro"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"
)

type mcpCompareIn struct {
	TaskIDs []int64 `json:"task_ids" validate:"required,min=2,max=8,unique,dive,gt=0" jsonschema:"Two to eight distinct backtest IDs, in comparison order"`
}

// btComparisonOut is a comparison with each metric's delta against the first task.
type btComparisonOut struct {
	*report.Comparison
	MetricDeltas []map[string]*float64 `json:"metric_deltas"`
}

// mcpOptimizeIn queues an optimization over the current configuration or inline YAML.
type mcpOptimizeIn struct{ OptimizeRequest }

func (in *mcpOptimizeIn) Validate() error {
	if strings.TrimSpace(in.IdempotencyKey) == "" || len(in.IdempotencyKey) > 128 {
		return op.Invalid("idempotency_key", "expected a nonempty key of at most 128 bytes")
	}
	if len(in.Configs) != 0 || len(in.Paths) != 0 {
		return artifactErr(artifact.ValidateConfigs(in.Configs, in.Paths))
	}
	return nil
}

type optimizeTrialsIn struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Optimization task ID"`
	op.PageIn
}

// optimizeTrialsOut is one page of an optimization: the trial and window lists advance together, each by
// at most limit rows, behind one composite cursor.
type optimizeTrialsOut struct {
	Task       OptimizeTask          `json:"task"`
	Trials     []opt.WorkbenchTrial  `json:"trials"`
	Windows    []opt.WorkbenchWindow `json:"windows"`
	NextCursor string                `json:"next_cursor,omitempty" jsonschema:"Opaque cursor for the next trials and windows; absent when both lists are complete"`
}

func (o optimizeTrialsOut) Next() string { return o.NextCursor }

type optimizeTrialDetailIn struct {
	TaskID int64  `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Optimization task ID"`
	Trial  string `json:"trial" query:"trial" validate:"required,len=12,alphanum" jsonschema:"12 character trial ID from get_optimize_trials"`
}

// trialCursor is the decoded position of an optimizeTrialsOut page.
type trialCursor struct {
	Trials  int `json:"t"`
	Windows int `json:"w"`
}

func (c trialCursor) String() string {
	raw, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func parseTrialCursor(text string) (c trialCursor, err error) {
	if text == "" {
		return c, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(text)
	if err != nil || json.Unmarshal(raw, &c) != nil || c.Trials < 0 || c.Windows < 0 {
		return trialCursor{}, op.Invalid("cursor", "cursor is not valid")
	}
	return c, nil
}

func (s *DevServer) registerMCPResearchTasks(r *mcp.Registry) { op.MCP(r, s.researchTaskOps()...) }

// researchTaskOps are the MCP tools that compare backtests and queue optimizations.
func (s *DevServer) researchTaskOps() []op.Op {
	return []op.Op{
		bind(s, mcpMeta("compare_backtest_results", "Compare two completed backtest results and return the first differing JSON Pointer", op.Read),
			func(ctx context.Context, in btDeterminismArgs) (repro.Comparison, error) {
				comparison, err := s.getBacktestDeterminism(ctx, in)
				if err != nil {
					return repro.Comparison{}, mcpResearchTaskError(err, "comparison", "left_task_id,right_task_id")
				}
				return comparison, nil
			}),
		bind(s, mcpMeta("compare_backtests", "Compare backtest inputs and metrics, with deltas against the first task", op.Read),
			func(ctx context.Context, in mcpCompareIn) (btComparisonOut, error) {
				comparison, err := s.compareBacktests(ctx, in.TaskIDs)
				if err != nil {
					return btComparisonOut{}, mcpResearchTaskError(err, "comparison", "task_ids")
				}
				deltas := make([]map[string]*float64, len(comparison.Tasks))
				baseline := comparison.Tasks[0].Metrics
				for i, row := range comparison.Tasks {
					deltas[i] = make(map[string]*float64, len(row.Metrics))
					for name, value := range row.Metrics {
						deltas[i][name] = nil
						if first := baseline[name]; first != nil && value != nil {
							delta := *value - *first
							deltas[i][name] = &delta
						}
					}
				}
				return btComparisonOut{comparison, deltas}, nil
			}),
		bind(s, mcpMeta("submit_optimize", "Queue an optimization from the current configuration or inline YAML", op.Run),
			func(ctx context.Context, in mcpOptimizeIn) (map[string]any, error) {
				if err := s.prepareMCPTaskStatus(ctx); err != nil {
					return nil, mcpResearchTaskError(err, "submission", "configs")
				}
				id, err := s.SubmitOptimize(ctx, in.OptimizeRequest)
				if err != nil {
					return nil, mcpResearchTaskError(err, "submission", "configs")
				}
				view, err := s.mcpGetTask(ctx, mcpTaskStatusArgs{TaskID: id}, op.SourceFrom(ctx))
				out, _ := view.(map[string]any)
				return out, err
			}),
	}
}

// optimizeTrialOps are the optimization result routes shared by the web UI and the MCP tools.
func (s *DevServer) optimizeTrialOps() []op.Op {
	return []op.Op{
		bind(s, withPaging(op.Meta{Name: "get_optimize_trials", Path: "/opt_trials", Level: op.Read, Idempotent: true, MaxBytes: mcpToolMaxBytes,
			Summary: "Read optimization progress and a bounded page of trials and rolling windows"}, 500, 100), s.optimizeTrialsPage),
		bind(s, op.Meta{Name: "get_opt_trial_detail", Path: "/opt_trial_detail", Level: op.Read, Idempotent: true, MaxBytes: mcpToolMaxBytes,
			Summary: "Read the stored detail of one optimization trial, including its parameters and per-window metrics. Use it after get_optimize_trials to examine a promising trial"},
			func(ctx context.Context, in optimizeTrialDetailIn) (trialDetailOut, error) {
				if err := s.checkOptimizeTask(ctx, in.TaskID); err != nil {
					return trialDetailOut{}, err
				}
				out, err := s.getOptimizeDetailCore(ctx, in.TaskID, in.Trial)
				if err != nil {
					return trialDetailOut{}, fiberToolError(err)
				}
				raw, _ := out["data"].(json.RawMessage)
				return trialDetailOut{Data: raw}, nil
			}),
	}
}

// checkOptimizeTask fails unless id is a readable optimization task, and records it as the result's task.
func (s *DevServer) checkOptimizeTask(ctx context.Context, id int64) error {
	task, err := s.mcpTask(ctx, id, op.SourceFrom(ctx), false)
	if err != nil {
		return err
	}
	if task.Mode != optimizeMode {
		return mcpError("lookup", "task_id", "optimization task was not found")
	}
	return nil
}

func (s *DevServer) optimizeTrialsPage(ctx context.Context, in optimizeTrialsIn) (optimizeTrialsOut, error) {
	cursor, err := parseTrialCursor(in.Cursor)
	if err != nil {
		return optimizeTrialsOut{}, err
	}
	if err := s.checkOptimizeTask(ctx, in.TaskID); err != nil {
		return optimizeTrialsOut{}, err
	}
	result, err := s.GetOptimizeTrials(ctx, in.TaskID)
	if err != nil {
		return optimizeTrialsOut{}, mcpResearchTaskError(err, "results", "task_id")
	}
	if op.IsMCP(ctx) {
		result.Task.Error = boundedDiagnostic(result.Task.Error)
	}
	trials := min(cursor.Trials, len(result.Trials))
	windows := min(cursor.Windows, len(result.Windows))
	trialEnd := min(trials+in.Limit, len(result.Trials))
	windowEnd := min(windows+in.Limit, len(result.Windows))
	out := optimizeTrialsOut{Task: result.Task, Trials: result.Trials[trials:trialEnd], Windows: result.Windows[windows:windowEnd]}
	if trialEnd < len(result.Trials) || windowEnd < len(result.Windows) {
		out.NextCursor = trialCursor{Trials: trialEnd, Windows: windowEnd}.String()
	}
	return out, nil
}

// mcpOptimizeTrialsResource is the first page of an optimization's trials for the resource template.
func (s *DevServer) mcpOptimizeTrialsResource(ctx context.Context, id int64, source *mcp.Source) (any, error) {
	page, err := s.optimizeTrialsPage(ctx, optimizeTrialsIn{TaskID: id, PageIn: op.PageIn{Limit: 100}})
	if err != nil {
		return nil, err
	}
	page.Task.Error = boundedDiagnostic(page.Task.Error)
	if page.NextCursor != "" {
		source.NextCursor = page.NextCursor
	}
	return page, nil
}

func mcpResearchTaskError(err error, stage, field string) error {
	var toolErr *mcp.ToolError
	if errors.As(err, &toolErr) {
		return toolErr
	}
	if errors.Is(err, sql.ErrNoRows) {
		return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: field, Reason: "research task was not found"}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var httpErr *fiber.Error
	if errors.As(err, &httpErr) {
		code := mcp.CodeInternal
		switch httpErr.Code {
		case fiber.StatusBadRequest:
			code, stage = mcp.CodeInvalidArgument, "validation"
		case fiber.StatusForbidden:
			code, stage = mcp.CodeForbidden, "authorization"
		case fiber.StatusNotFound:
			code, stage = mcp.CodeNotFound, "lookup"
		case fiber.StatusConflict:
			code, stage = mcp.CodeConflict, "conflict"
		case fiber.StatusTooManyRequests:
			return &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "rate_limit", Field: field,
				Reason: boundedDiagnostic(httpErr.Message), Retryable: true, RetryAfterMS: 1000}
		case fiber.StatusServiceUnavailable:
			return &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: stage, Field: field,
				Reason: boundedDiagnostic(httpErr.Message), Retryable: true, RetryAfterMS: 1000}
		}
		return &mcp.ToolError{Code: code, Stage: stage, Field: field, Reason: boundedDiagnostic(httpErr.Message)}
	}
	return &mcp.ToolError{Code: mcp.CodeInternal, Stage: stage, Field: field, Reason: "research task operation failed"}
}
