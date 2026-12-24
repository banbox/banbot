package research

import (
	"context"
	"errors"
	"github.com/banbox/banbot/web/workspace/btops"
	"github.com/banbox/banbot/web/workspace/devapi"
	"strings"

	"github.com/banbox/banbot/opt/repro"
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/optimize"
	"github.com/banbox/banbot/web/workspace/report"
)

// mcpOptimizeIn queues an optimization over the current configuration or inline YAML.
type mcpOptimizeIn struct{ optimize.Request }

func (in *mcpOptimizeIn) Validate() error {
	if strings.TrimSpace(in.IdempotencyKey) == "" || len(in.IdempotencyKey) > 128 {
		return op.Invalid("idempotency_key", "expected a nonempty key of at most 128 bytes")
	}
	if len(in.Configs) != 0 || len(in.Paths) != 0 {
		return btops.ArtifactErr(artifact.ValidateConfigs(in.Configs, in.Paths))
	}
	return nil
}

func (s *Handlers) RegisterMCPResearchTasks(r *mcp.Registry) { op.MCP(r, s.researchTaskOps()...) }

// researchTaskOps are the MCP tools that compare backtests and queue optimizations.
func (s *Handlers) researchTaskOps() []op.Op {
	return []op.Op{
		devapi.Bind(s, devapi.McpMeta("compare_backtest_results", "Check whether two completed backtests give identical results, returning the first differing JSON Pointer. To compare performance use compare_backtests", op.Read),
			func(ctx context.Context, in btops.DeterminismArgs) (repro.Comparison, error) {
				comparison, err := s.bt.Report.Determinism(ctx, in)
				if err != nil {
					return repro.Comparison{}, devapi.McpResearchTaskError(err, "comparison", "left_task_id,right_task_id")
				}
				return comparison, nil
			}),
		devapi.Bind(s, devapi.McpMeta("compare_backtests", "Compare the performance metrics and inputs of 2 to 8 backtests, with deltas against the first task", op.Read),
			func(ctx context.Context, in report.CompareIn) (report.DeltaComparison, error) {
				comparison, err := s.bt.Report.Compare(ctx, in.TaskIDs)
				if err != nil {
					return report.DeltaComparison{}, devapi.McpResearchTaskError(err, "comparison", "task_ids")
				}
				return comparison.WithDeltas(), nil
			}),
		devapi.Bind(s, devapi.McpMeta("submit_optimize", "Queue an optimization from the current configuration or inline YAML", op.Run),
			func(ctx context.Context, in mcpOptimizeIn) (map[string]any, error) {
				if err := s.bt.PrepareMCPTaskStatus(ctx); err != nil {
					return nil, devapi.McpResearchTaskError(err, "submission", "configs")
				}
				scrub := func(text string) string { return text }
				if len(in.Request.Configs) > 0 {
					paths := in.Request.Paths
					if len(paths) == 0 {
						paths = artifact.DefaultPaths(in.Request.Configs)
					}
					var err error
					in.Request.Configs, in.Request.Paths, scrub, err = s.Workspace().Under(s.ProjectPath, in.Request.Configs, paths, false)
					if err != nil {
						return nil, devapi.McpError("validation", "configs", err.Error())
					}
				}
				id, err := s.SubmitOptimize(ctx, in.Request)
				if err != nil {
					out := devapi.McpResearchTaskError(err, "submission", "configs")
					var failure *mcp.ToolError
					if errors.As(out, &failure) {
						failure.Reason = scrub(failure.Reason)
					}
					return nil, out
				}
				view, err := s.bt.McpGetTask(ctx, backtest.McpTaskStatusArgs{TaskID: id}, op.SourceFrom(ctx))
				out, _ := view.(map[string]any)
				return out, err
			}),
	}
}

// optimizeTrialOps are the optimization result routes shared by the web UI and the MCP tools.
func (s *Handlers) optimizeTrialOps() []op.Op {
	return []op.Op{
		devapi.Bind(s, btops.WithPaging(op.Meta{Name: "get_optimize_trials", Path: "/opt_trials", Level: op.Read, Idempotent: true, MaxBytes: devapi.McpToolMaxBytes,
			Summary: "Read optimization progress and a bounded page of trials and rolling windows"}, 500, 100), s.optimizeTrialsPage),
		devapi.Bind(s, op.Meta{Name: "get_opt_trial_detail", Path: "/opt_trial_detail", Level: op.Read, Idempotent: true, MaxBytes: devapi.McpToolMaxBytes,
			Summary: "Read the stored detail of one optimization trial, including its parameters and per-window metrics. Use it after get_optimize_trials to examine a promising trial"},
			func(ctx context.Context, in optimize.TrialDetailIn) (optimize.TrialDetailOut, error) {
				if err := s.checkOptimizeTask(ctx, in.TaskID); err != nil {
					return optimize.TrialDetailOut{}, err
				}
				raw, err := s.OptimizeDetail(ctx, in.TaskID, in.Trial)
				return optimize.TrialDetailOut{Data: raw}, devapi.FiberToolError(err)
			}),
	}
}

// checkOptimizeTask fails unless id is a readable optimization task, and records it as the result's task.
func (s *Handlers) checkOptimizeTask(ctx context.Context, id int64) error {
	task, err := s.McpTask(ctx, id, op.SourceFrom(ctx), false)
	if err == nil && task.Mode != common.OptimizeMode {
		err = devapi.McpError("lookup", "task_id", "optimization task was not found")
	}
	return err
}

func (s *Handlers) optimizeTrialsPage(ctx context.Context, in optimize.TrialsIn) (optimize.Page, error) {
	if err := s.checkOptimizeTask(ctx, in.TaskID); err != nil {
		return optimize.Page{}, err
	}
	result, err := s.OptimizeTrials(ctx, in.TaskID, false)
	if err != nil {
		return optimize.Page{}, devapi.McpResearchTaskError(err, "results", "task_id")
	}
	if op.IsMCP(ctx) {
		result.Task.Error = fail.Bounded(result.Task.Error)
	}
	page, err := result.Page(in.Cursor, in.Limit)
	return page, devapi.WorkspaceError(err)
}

// McpOptimizeTrialsResource is the first page of an optimization's trials for the resource template.
func (s *Handlers) McpOptimizeTrialsResource(ctx context.Context, id int64, source *mcp.Source) (any, error) {
	page, err := s.optimizeTrialsPage(ctx, optimize.TrialsIn{TaskID: id, PageIn: op.PageIn{Limit: 100}})
	if err != nil {
		return nil, err
	}
	page.Task.Error = fail.Bounded(page.Task.Error)
	if page.NextCursor != "" {
		source.NextCursor = page.NextCursor
	}
	return page, nil
}
