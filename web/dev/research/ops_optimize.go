package research

import (
	"context"
	"slices"

	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/optimize"
	"github.com/banbox/banbot/web/workspace/report"
)

// OptimizeOps are the optimization routes of the web UI.
func (s *Handlers) OptimizeOps() []op.Op {
	return slices.Concat(s.optimizeTrialOps(), []op.Op{
		common.Bind(s, common.ReadMeta("get_bt_optimize_draft", "/bt_optimize_draft", "Build an optimization draft from a finished backtest"), s.getBacktestOptimizeDraft),
		common.Bind(s, common.ReadMeta("get_opt_options", "/opt_options", "List the samplers and selection objectives"), optimize.Options),
		common.Bind(s, op.Meta{Name: "run_optimize", Method: "POST", Path: "/run_optimize", Level: op.Run, NoMCP: true,
			Summary: "Queue an optimization from the editor configuration"},
			func(ctx context.Context, in optimize.RunIn) (optimize.RunOut, error) {
				req := in.Request
				if in.SourceTaskID != 0 {
					if err := s.restoreOptimizeDraft(ctx, in.SourceTaskID, &req); err != nil {
						return optimize.RunOut{}, err
					}
				}
				id, err := s.SubmitOptimize(ctx, req)
				if err != nil && in.SourceTaskID != 0 {
					err = draftSubmitError(err)
				}
				return optimize.RunOut{TaskID: id}, err
			}),
		common.Bind(s, backtest.WithPaging(common.ReadMeta("list_opt_tasks", "/opt_tasks", "List optimization tasks newest first"), 100, 50), s.listOptimizeTasks),
		common.Bind(s, op.Meta{Name: "get_opt_trial_draft", Path: "/opt_trial_draft", Level: op.Read, Idempotent: true, NoMCP: true, NoStore: true,
			Summary: "Build a backtest draft from one optimization trial"}, s.getOptimizeTrialDraft),
		common.Bind(s, common.WriteMeta("cancel_optimize", "/cancel_optimize", "Cancel a queued or running optimization", op.Run),
			func(ctx context.Context, in optimize.TaskIn) (optimize.RunOut, error) {
				if _, err := s.CancelResearchTask(ctx, in.ID, common.OptimizeMode); err != nil {
					return optimize.RunOut{}, err
				}
				return optimize.RunOut{TaskID: in.ID}, nil
			}),
		common.Bind(s, backtest.WithPaging(common.ReadMeta("get_bt_factor_timeline", "/bt_factor_timeline", "Read a page of factor decisions of a backtest"), report.FactorPageSize, report.FactorPageSize), s.bt.GetFactorTimelinePage),
		common.Bind(s, common.WriteMeta("bt_data_draft", "/bt_data_draft", "Build a K-line backtest draft from a stored series", op.Read), s.getDataBacktestDraft),
		common.Bind(s, common.ReadMeta("compare_backtest_results_ui", "/compare_backtest_results", "Compare two backtest results for determinism"), s.bt.GetBacktestDeterminism),
		common.Bind(s, common.ReadMeta("get_bt_benchmark", "/bt_benchmark", "Compare a backtest with buy-and-hold of a benchmark symbol"), s.bt.GetBacktestBenchmark),
		common.Bind(s, common.ReadMeta("get_bt_research_curve", "/bt_research_curve", "Read the equity curve of a research backtest"), s.bt.GetResearchCurve),
	})
}
