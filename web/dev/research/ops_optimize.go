package research

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/optimize"
	"github.com/banbox/banbot/web/workspace/report"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"github.com/gofiber/fiber/v2"
)

type optListIn struct {
	op.PageIn
}

type optTaskIn struct {
	ID int64 `json:"id" query:"id" validate:"required,gt=0" jsonschema:"Optimization task ID"`
}

type optOptionsOut struct {
	Samplers []string `json:"samplers"`
	Pickers  []string `json:"pickers"`
}

type optTrialIn struct {
	ID    int64  `json:"id" query:"id" validate:"required,gt=0" jsonschema:"Optimization task ID"`
	Trial string `json:"trial" query:"trial" validate:"required,len=12" jsonschema:"Trial ID"`
}

type optRunIn struct {
	OptimizeRequest
	SourceTaskID int64 `json:"source_task_id,omitempty" jsonschema:"Backtest or trial task whose saved draft supplies the configuration"`
}

type optRunOut struct {
	TaskID int64 `json:"task_id"`
}

type draftOut struct {
	Config string                `json:"config"`
	Source wresearch.DraftSource `json:"source"`
}

type trialDraftOut struct {
	draftOut
	Legacy bool `json:"legacy"`
}

type trialDetailOut struct {
	Data json.RawMessage `json:"data"`
}

// OptimizeOps are the optimization routes of the web UI.
func (s *Handlers) OptimizeOps() []op.Op {
	return slices.Concat(s.optimizeTrialOps(), []op.Op{
		common.Bind(s, common.ReadMeta("get_bt_optimize_draft", "/bt_optimize_draft", "Build an optimization draft from a finished backtest"), s.getBacktestOptimizeDraft),
		common.Bind(s, common.ReadMeta("get_opt_options", "/opt_options", "List the samplers and selection objectives"),
			func(context.Context, struct{}) (optOptionsOut, error) {
				return optOptionsOut{Samplers: optimize.Samplers(), Pickers: opt.OptPickerNames()}, nil
			}),
		common.Bind(s, op.Meta{Name: "run_optimize", Method: "POST", Path: "/run_optimize", Level: op.Run, NoMCP: true,
			Summary: "Queue an optimization from the editor configuration"},
			func(ctx context.Context, in optRunIn) (optRunOut, error) {
				req := in.OptimizeRequest
				if in.SourceTaskID != 0 {
					if err := s.restoreOptimizeDraft(ctx, in.SourceTaskID, &req); err != nil {
						return optRunOut{}, err
					}
				}
				id, err := s.SubmitOptimize(ctx, req)
				if err != nil {
					if in.SourceTaskID != 0 {
						var failure *fiber.Error
						if errors.As(err, &failure) && failure.Code < 500 {
							return optRunOut{}, fiber.NewError(failure.Code, "optimization draft failed validation")
						}
						return optRunOut{}, fiber.NewError(fiber.StatusInternalServerError, "could not submit optimization draft")
					}
					return optRunOut{}, err
				}
				return optRunOut{TaskID: id}, nil
			}),
		common.Bind(s, backtest.WithPaging(common.ReadMeta("list_opt_tasks", "/opt_tasks", "List optimization tasks newest first"), 100, 50), s.listOptimizeTasks),
		common.Bind(s, op.Meta{Name: "get_opt_trial_draft", Path: "/opt_trial_draft", Level: op.Read, Idempotent: true, NoMCP: true, NoStore: true,
			Summary: "Build a backtest draft from one optimization trial"}, s.getOptimizeTrialDraft),
		common.Bind(s, common.WriteMeta("cancel_optimize", "/cancel_optimize", "Cancel a queued or running optimization", op.Run),
			func(ctx context.Context, in optTaskIn) (optRunOut, error) {
				if _, err := s.CancelResearchTask(ctx, in.ID, common.OptimizeMode); err != nil {
					return optRunOut{}, err
				}
				return optRunOut{TaskID: in.ID}, nil
			}),
		common.Bind(s, backtest.WithPaging(common.ReadMeta("get_bt_factor_timeline", "/bt_factor_timeline", "Read a page of factor decisions of a backtest"), report.FactorPageSize, report.FactorPageSize), s.bt.GetFactorTimelinePage),
		common.Bind(s, common.WriteMeta("bt_data_draft", "/bt_data_draft", "Build a K-line backtest draft from a stored series", op.Read), s.getDataBacktestDraft),
		common.Bind(s, common.ReadMeta("compare_backtest_results_ui", "/compare_backtest_results", "Compare two backtest results for determinism"), s.bt.GetBacktestDeterminism),
		common.Bind(s, common.ReadMeta("get_bt_benchmark", "/bt_benchmark", "Compare a backtest with buy-and-hold of a benchmark symbol"), s.bt.GetBacktestBenchmark),
		common.Bind(s, common.ReadMeta("get_bt_research_curve", "/bt_research_curve", "Read the equity curve of a research backtest"), s.bt.GetResearchCurve),
	})
}
