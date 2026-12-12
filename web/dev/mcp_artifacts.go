package dev

import (
	"context"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

type mcpArtifactRun struct {
	Configs  map[string]string `json:"configs"`
	Paths    []string          `json:"paths,omitempty"`
	Separate bool              `json:"separate,omitempty"`
}

type mcpArtifactBatchArgs struct {
	Key  string           `json:"idempotency_key"`
	Runs []mcpArtifactRun `json:"runs" jsonschema:"1 to 64 inline backtest configurations"`
}

type mcpArtifactGridArgs struct {
	mcpArtifactRun
	Key  string               `json:"idempotency_key"`
	Grid map[string][]float64 `json:"grid" jsonschema:"Time-series policy parameters with up to 64 combinations"`
}

type mcpArtifactRerunArgs struct {
	mcpTaskArgs
	Key string `json:"idempotency_key"`
}

type mcpArtifactResultArgs struct {
	mcpTaskArgs
	Result int `json:"result,omitempty" jsonschema:"Zero-based result index"`
}

type mcpArtifactOrderArgs struct {
	mcpArtifactResultArgs
	OrderID int64 `json:"order_id"`
	Offset  int   `json:"offset,omitempty"`
}

type mcpArtifactFactorArgs struct {
	mcpArtifactResultArgs
	Offset int `json:"offset,omitempty"`
	Line   int `json:"line,omitempty" jsonschema:"Decision line from the timeline to inspect"`
}

type mcpArtifactBatchLookup struct {
	BatchID string `json:"batch_id"`
}

func (s *DevServer) registerArtifactTools(reg *mcp.Registry) {
	op.RegisterTool(reg, "submit_backtest_batch", "Queue up to 64 backtests atomically from inline YAML", mcp.Run,
		func(ctx context.Context, args mcpArtifactBatchArgs, _ *mcp.Source) (any, error) {
			return s.submitMCPArtifactBatch(ctx, "backtest_batch", args.Key, args.Runs, nil)
		})
	op.RegisterTool(reg, "submit_backtest_grid", "Queue a time-series parameter grid of up to 64 backtests", mcp.Run,
		func(ctx context.Context, args mcpArtifactGridArgs, _ *mcp.Source) (any, error) {
			return s.submitMCPArtifactBatch(ctx, "backtest_grid", args.Key, []mcpArtifactRun{args.mcpArtifactRun}, args.Grid)
		})
	op.RegisterTool(reg, "get_backtest_batch", "Find persistent task IDs in a backtest batch", mcp.Read,
		func(ctx context.Context, args mcpArtifactBatchLookup, _ *mcp.Source) (any, error) {
			return s.mcpArtifactBatch(ctx, args.BatchID)
		})
	op.RegisterTool(reg, "rerun_backtest", "Queue a new backtest from a saved configuration snapshot", mcp.Run,
		func(ctx context.Context, args mcpArtifactRerunArgs, source *mcp.Source) (any, error) {
			return s.rerunMCPArtifact(ctx, args, source)
		})
	op.RegisterTool(reg, "get_backtest_config_snapshot", "Read a sanitized backtest configuration snapshot", mcp.Read,
		func(ctx context.Context, args mcpTaskArgs, source *mcp.Source) (any, error) {
			return s.mcpBacktestConfigSnapshot(ctx, args.TaskID, source)
		})
	op.RegisterTool(reg, "get_backtest_report_snapshot", "Read the sanitized metrics of one backtest report", mcp.Read,
		func(ctx context.Context, args mcpArtifactResultArgs, source *mcp.Source) (any, error) {
			return s.mcpBacktestReportSnapshot(ctx, args.TaskID, args.Result, source)
		})
	op.RegisterTool(reg, "get_backtest_order_lifecycle", "Read a page of recorded backtest order events", mcp.Read,
		func(ctx context.Context, args mcpArtifactOrderArgs, source *mcp.Source) (any, error) {
			return s.mcpBacktestOrderLifecycle(ctx, args, source)
		})
	op.RegisterTool(reg, "get_backtest_factor_timeline", "Read a page of factor decisions and optional selected decision evidence", mcp.Read,
		func(ctx context.Context, args mcpArtifactFactorArgs, source *mcp.Source) (any, error) {
			return s.mcpBacktestFactorTimeline(ctx, args, source)
		})
}

func artifactError(code, field, reason string) *mcp.ToolError {
	result := &mcp.ToolError{Code: code, Stage: "artifact", Field: field, Reason: reason}
	if code == mcp.CodeInProgress {
		result.Retryable, result.RetryAfterMS = true, 1000
	}
	return result
}
