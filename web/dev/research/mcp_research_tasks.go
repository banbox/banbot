package research

import (
	"context"
	"encoding/json"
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
		return backtest.ArtifactErr(artifact.ValidateConfigs(in.Configs, in.Paths))
	}
	return nil
}

type optimizeTrialsIn struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Optimization task ID"`
	op.PageIn
}

type optimizeTrialDetailIn struct {
	TaskID int64  `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Optimization task ID"`
	Trial  string `json:"trial" query:"trial" validate:"required,len=12,alphanum" jsonschema:"12 character trial ID from get_optimize_trials"`
}

func (s *Handlers) RegisterMCPResearchTasks(r *mcp.Registry) { op.MCP(r, s.researchTaskOps()...) }

// researchTaskOps are the MCP tools that compare backtests and queue optimizations.
func (s *Handlers) researchTaskOps() []op.Op {
	return []op.Op{
		common.Bind(s, common.McpMeta("compare_backtest_results", "Compare two completed backtest results and return the first differing JSON Pointer", op.Read),
			func(ctx context.Context, in backtest.BtDeterminismArgs) (repro.Comparison, error) {
				comparison, err := s.bt.GetBacktestDeterminism(ctx, in)
				if err != nil {
					return repro.Comparison{}, common.McpResearchTaskError(err, "comparison", "left_task_id,right_task_id")
				}
				return comparison, nil
			}),
		common.Bind(s, common.McpMeta("compare_backtests", "Compare backtest inputs and metrics, with deltas against the first task", op.Read),
			func(ctx context.Context, in mcpCompareIn) (btComparisonOut, error) {
				comparison, err := s.bt.CompareBacktests(ctx, in.TaskIDs)
				if err != nil {
					return btComparisonOut{}, common.McpResearchTaskError(err, "comparison", "task_ids")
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
		common.Bind(s, common.McpMeta("submit_optimize", "Queue an optimization from the current configuration or inline YAML", op.Run),
			func(ctx context.Context, in mcpOptimizeIn) (map[string]any, error) {
				if err := s.bt.PrepareMCPTaskStatus(ctx); err != nil {
					return nil, common.McpResearchTaskError(err, "submission", "configs")
				}
				id, err := s.SubmitOptimize(ctx, in.OptimizeRequest)
				if err != nil {
					return nil, common.McpResearchTaskError(err, "submission", "configs")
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
		common.Bind(s, backtest.WithPaging(op.Meta{Name: "get_optimize_trials", Path: "/opt_trials", Level: op.Read, Idempotent: true, MaxBytes: common.McpToolMaxBytes,
			Summary: "Read optimization progress and a bounded page of trials and rolling windows"}, 500, 100), s.optimizeTrialsPage),
		common.Bind(s, op.Meta{Name: "get_opt_trial_detail", Path: "/opt_trial_detail", Level: op.Read, Idempotent: true, MaxBytes: common.McpToolMaxBytes,
			Summary: "Read the stored detail of one optimization trial, including its parameters and per-window metrics. Use it after get_optimize_trials to examine a promising trial"},
			func(ctx context.Context, in optimizeTrialDetailIn) (trialDetailOut, error) {
				if err := s.checkOptimizeTask(ctx, in.TaskID); err != nil {
					return trialDetailOut{}, err
				}
				out, err := s.getOptimizeDetailCore(ctx, in.TaskID, in.Trial)
				if err != nil {
					return trialDetailOut{}, common.FiberToolError(err)
				}
				raw, _ := out["data"].(json.RawMessage)
				return trialDetailOut{Data: raw}, nil
			}),
	}
}

// checkOptimizeTask fails unless id is a readable optimization task, and records it as the result's task.
func (s *Handlers) checkOptimizeTask(ctx context.Context, id int64) error {
	task, err := s.McpTask(ctx, id, op.SourceFrom(ctx), false)
	if err != nil {
		return err
	}
	if task.Mode != common.OptimizeMode {
		return common.McpError("lookup", "task_id", "optimization task was not found")
	}
	return nil
}

func (s *Handlers) optimizeTrialsPage(ctx context.Context, in optimizeTrialsIn) (optimize.Page, error) {
	if err := s.checkOptimizeTask(ctx, in.TaskID); err != nil {
		return optimize.Page{}, err
	}
	result, err := s.GetOptimizeTrials(ctx, in.TaskID)
	if err != nil {
		return optimize.Page{}, common.McpResearchTaskError(err, "results", "task_id")
	}
	if op.IsMCP(ctx) {
		result.Task.Error = fail.Bounded(result.Task.Error)
	}
	page, err := result.Page(in.Cursor, in.Limit)
	return page, common.WorkspaceError(err)
}

// McpOptimizeTrialsResource is the first page of an optimization's trials for the resource template.
func (s *Handlers) McpOptimizeTrialsResource(ctx context.Context, id int64, source *mcp.Source) (any, error) {
	page, err := s.optimizeTrialsPage(ctx, optimizeTrialsIn{TaskID: id, PageIn: op.PageIn{Limit: 100}})
	if err != nil {
		return nil, err
	}
	page.Task.Error = fail.Bounded(page.Task.Error)
	if page.NextCursor != "" {
		source.NextCursor = page.NextCursor
	}
	return page, nil
}
