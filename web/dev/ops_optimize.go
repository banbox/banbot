package dev

import (
	"context"
	"encoding/json"
	"errors"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"maps"
	"slices"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/optimize"
	"github.com/banbox/banbot/web/workspace/report"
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

// optimizeOps are the optimization routes of the web UI.
func (s *DevServer) optimizeOps() []op.Op {
	return slices.Concat(s.optimizeTrialOps(), []op.Op{
		bind(s, readMeta("get_bt_optimize_draft", "/bt_optimize_draft", "Build an optimization draft from a finished backtest"), s.getBacktestOptimizeDraft),
		bind(s, readMeta("get_opt_options", "/opt_options", "List the samplers and selection objectives"),
			func(context.Context, struct{}) (optOptionsOut, error) {
				return optOptionsOut{Samplers: optimize.Samplers(), Pickers: slices.Sorted(maps.Keys(opt.MapCalcOptBest))}, nil
			}),
		bind(s, op.Meta{Name: "run_optimize", Method: "POST", Path: "/run_optimize", Level: op.Run, NoMCP: true,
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
		bind(s, withPaging(readMeta("list_opt_tasks", "/opt_tasks", "List optimization tasks newest first"), 100, 50), s.listOptimizeTasks),
		bind(s, op.Meta{Name: "get_opt_trial_draft", Path: "/opt_trial_draft", Level: op.Read, Idempotent: true, NoMCP: true, NoStore: true,
			Summary: "Build a backtest draft from one optimization trial"}, s.getOptimizeTrialDraft),
		bind(s, writeMeta("cancel_optimize", "/cancel_optimize", "Cancel a queued or running optimization", op.Run),
			func(ctx context.Context, in optTaskIn) (optRunOut, error) {
				if _, err := s.cancelResearchTask(ctx, in.ID, optimizeMode); err != nil {
					return optRunOut{}, err
				}
				return optRunOut{TaskID: in.ID}, nil
			}),
		bind(s, withPaging(readMeta("get_bt_factor_timeline", "/bt_factor_timeline", "Read a page of factor decisions of a backtest"), report.FactorPageSize, report.FactorPageSize), s.getFactorTimelinePage),
		bind(s, writeMeta("bt_data_draft", "/bt_data_draft", "Build a K-line backtest draft from a stored series", op.Read), s.getDataBacktestDraft),
		bind(s, readMeta("compare_backtest_results_ui", "/compare_backtest_results", "Compare two backtest results for determinism"), s.getBacktestDeterminism),
		bind(s, readMeta("get_bt_benchmark", "/bt_benchmark", "Compare a backtest with buy-and-hold of a benchmark symbol"), s.getBacktestBenchmark),
		bind(s, readMeta("get_bt_research_curve", "/bt_research_curve", "Read the equity curve of a research backtest"), s.getResearchCurve),
	})
}

// btFactorTimelineIn pages the factor decisions of a backtest; line selects one decision for inspection.
type btFactorTimelineIn struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"required,gt=0"`
	Result int   `json:"result,omitempty" query:"result" validate:"min=0" jsonschema:"Zero-based result index"`
	Line   int   `json:"line,omitempty" query:"line" validate:"min=0" jsonschema:"Decision line from the timeline to inspect"`
	op.PageIn
}

// factorTimelineIn is the position of one timeline read.
type factorTimelineIn struct {
	TaskID       int64
	Result, Line int
	Offset       int
}

func (s *DevServer) getFactorTimelinePage(ctx context.Context, in btFactorTimelineIn) (factorTimelineOut, error) {
	offset, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return factorTimelineOut{}, err
	}
	report, err := s.getFactorTimeline(ctx, factorTimelineIn{TaskID: in.TaskID, Result: in.Result, Line: in.Line, Offset: int(offset)})
	if err != nil {
		return factorTimelineOut{}, err
	}
	return pageFactorTimeline(report, int(offset), in.Limit), nil
}
