package dev

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
)

type mcpCompareArgs struct {
	TaskIDs []int64 `json:"task_ids" jsonschema:"Two to eight distinct backtest IDs, in comparison order"`
}

type mcpOptimizeCursor struct {
	TrialOffset  int `json:"trial_offset,omitempty"`
	WindowOffset int `json:"window_offset,omitempty"`
}

type mcpOptimizeTrialsArgs struct {
	mcpTaskArgs
	mcpOptimizeCursor
	Limit int64 `json:"limit,omitempty" jsonschema:"Maximum rows per trial and window list (default 100, up to 500)"`
}

func (s *DevServer) registerMCPResearchTasks(r *mcp.Registry) {
	s.installScriptTaskSubmitter()
	mcp.Register(r, "compare_backtest_results", "Compare two completed backtest results and return the first differing JSON Pointer", mcp.Read,
		func(ctx context.Context, args btDeterminismArgs, _ *mcp.Source) (any, error) {
			comparison, err := s.compareBacktestResults(ctx, args)
			if err != nil {
				return nil, mcpResearchTaskError(err, "comparison", "left_task_id,right_task_id")
			}
			return comparison, nil
		})
	mcp.Register(r, "cancel_task", "Cancel a queued or locally running backtest or optimization", mcp.Run,
		func(ctx context.Context, args mcpTaskArgs, source *mcp.Source) (any, error) {
			if args.TaskID <= 0 {
				return nil, mcpError("validation", "task_id", "expected a positive task ID")
			}
			source.TaskID = &args.TaskID
			task, err := s.cancelResearchTask(ctx, args.TaskID, "")
			if err != nil {
				return nil, mcpResearchTaskError(err, "cancellation", "task_id")
			}
			return s.mcpGetTask(ctx, mcpTaskStatusArgs{TaskID: task.ID}, source)
		})
	mcp.Register(r, "compare_backtests", "Compare backtest inputs and metrics, with deltas against the first task", mcp.Read,
		func(ctx context.Context, args mcpCompareArgs, _ *mcp.Source) (any, error) {
			comparison, err := s.compareBacktests(ctx, args.TaskIDs)
			if err != nil {
				return nil, mcpResearchTaskError(err, "comparison", "task_ids")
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
			return struct {
				*btComparison
				MetricDeltas []map[string]*float64 `json:"metric_deltas"`
			}{comparison, deltas}, nil
		})
	mcp.Register(r, "submit_optimize", "Queue an optimization from the current configuration or inline YAML", mcp.Run,
		func(ctx context.Context, args OptimizeRequest, source *mcp.Source) (any, error) {
			if strings.TrimSpace(args.IdempotencyKey) == "" || len(args.IdempotencyKey) > 128 {
				return nil, mcpError("validation", "idempotency_key", "expected a nonempty key of at most 128 bytes")
			}
			if len(args.Configs) != 0 || len(args.Paths) != 0 {
				if err := validateMCPConfigs(preflightArgs{Configs: args.Configs, Paths: args.Paths}); err != nil {
					return nil, err
				}
			}
			if err := s.prepareMCPTaskStatus(ctx); err != nil {
				return nil, mcpResearchTaskError(err, "submission", "configs")
			}
			id, err := s.SubmitOptimize(ctx, args)
			if err != nil {
				return nil, mcpResearchTaskError(err, "submission", "configs")
			}
			return s.mcpGetTask(ctx, mcpTaskStatusArgs{TaskID: id}, source)
		})
	mcp.Register(r, "get_optimize_trials", "Read optimization progress and a bounded page of trials and rolling windows", mcp.Read, s.mcpGetOptimizeTrials)
}

func (s *DevServer) mcpGetOptimizeTrials(ctx context.Context, args mcpOptimizeTrialsArgs, source *mcp.Source) (any, error) {
	if args.TrialOffset < 0 || args.WindowOffset < 0 {
		return nil, mcpError("validation", "cursor", "expected nonnegative offsets")
	}
	task, err := s.mcpTask(ctx, args.TaskID, source, false)
	if err != nil {
		return nil, err
	}
	if task.Mode != optimizeMode {
		return nil, mcpError("lookup", "task_id", "optimization task was not found")
	}
	result, err := s.GetOptimizeTrials(ctx, args.TaskID)
	if err != nil {
		return nil, mcpResearchTaskError(err, "results", "task_id")
	}
	result.Task.Error = boundedDiagnostic(result.Task.Error)
	limit := int(pageLimit(args.Limit, 100, 500))
	trialStart := min(args.TrialOffset, len(result.Trials))
	windowStart := min(args.WindowOffset, len(result.Windows))
	trialEnd := min(trialStart+limit, len(result.Trials))
	windowEnd := min(windowStart+limit, len(result.Windows))
	if trialEnd < len(result.Trials) || windowEnd < len(result.Windows) {
		source.NextCursor = mcpOptimizeCursor{TrialOffset: trialEnd, WindowOffset: windowEnd}
	}
	result.Trials = result.Trials[trialStart:trialEnd]
	result.Windows = result.Windows[windowStart:windowEnd]
	return result, nil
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
