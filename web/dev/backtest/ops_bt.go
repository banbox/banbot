package backtest

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/report"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/gofiber/fiber/v2"
)

type runBtOut struct {
	ID   int64  `json:"id"`
	Path string `json:"path"`
}

type btGridIn struct {
	Configs  map[string]string     `json:"configs" validate:"required"`
	Paths    []string              `json:"paths,omitempty"`
	Separate bool                  `json:"separate,omitempty"`
	Grid     map[string][]*float64 `json:"grid" validate:"required"`
}

type btGridOut struct {
	BatchID string  `json:"batchId"`
	IDs     []int64 `json:"ids"`
}

// BtReportOps are the backtest report reads and writes of the web UI plus the editor preflight and submission.
func (s *Handlers) BtReportOps() []op.Op {
	return slices.Concat(s.Report.UIOps(), []op.Op{
		op.Operation[*Handlers, PreflightArgs, *common.BacktestInspection]{
			Meta: op.Meta{Name: "backtest_preflight_ui", Method: "POST", Path: "/backtest_preflight", Level: op.Read, NoMCP: true,
				Summary: "Validate editor YAML and inspect local K-line coverage"},
			Handle: func(ctx context.Context, s *Handlers, in PreflightArgs) (*common.BacktestInspection, error) {
				if _, err := s.DraftSecrets.Resolve(op.PrincipalSameOrigin(ctx), in.Configs, in.Paths); err != nil {
					return nil, HttpFailure(err)
				}
				inspection, err := s.BacktestPreflightInspection(ctx, &in)
				switch {
				case errors.Is(err, wresearch.ErrPreflightUnavailable):
					return nil, fiber.NewError(fiber.StatusServiceUnavailable, err.Error())
				case err != nil:
					return nil, fiber.NewError(fiber.StatusBadRequest, err.Error())
				}
				return inspection, nil
			},
		}.Bind(s),
		op.Operation[*Handlers, RunBacktestArgs, runBtOut]{
			Meta: op.Meta{Name: "run_backtest", Method: "POST", Path: "/run_backtest", Level: op.Run, NoMCP: true,
				Summary: "Queue a backtest from editor YAML"},
			Handle: func(ctx context.Context, s *Handlers, in RunBacktestArgs) (runBtOut, error) {
				resolved, err := s.DraftSecrets.Resolve(op.PrincipalSameOrigin(ctx), in.Configs, in.Paths)
				if err != nil {
					return runBtOut{}, HttpFailure(err)
				}
				task, err := s.SubmitBacktest(ctx, &in, nil)
				if err != nil && resolved {
					return runBtOut{}, devapi.BacktestDraftSubmitError(err)
				}
				if err != nil {
					return runBtOut{}, err
				}
				return runBtOut{ID: task.ID, Path: task.Path}, nil
			},
		}.Bind(s),
	})
}

// ReportFileOps are the report pages and file downloads; they answer with a stream, not JSON.
func (s *Handlers) ReportFileOps() []op.Op { return s.Report.FileOps() }

// BtExtOps are the backtest cancel, re-run and grid operations of the web UI. download is the data download
// status route that precedes the backtest routes.
func (s *Handlers) BtExtOps(download op.Op) []op.Op {
	return []op.Op{
		download,
		devapi.Pure(devapi.WriteMeta("cancel_backtest", "/cancel_backtest", "Cancel a queued or running backtest", op.Run),
			func(ctx context.Context, in BtTaskID) (common.CancelOut, error) {
				if _, err := s.CancelResearchTask(ctx, in.TaskID, "backtest"); err != nil {
					return common.CancelOut{}, err
				}
				return common.CancelOut{ID: in.TaskID, Status: tasks.StatusCancelled, Stage: "cancelled", Terminal: true}, nil
			}),
		devapi.Pure(devapi.WriteMeta("rerun_backtest_ui", "/rerun_backtest", "Queue a new backtest from a saved configuration snapshot", op.Run),
			func(ctx context.Context, in BtTaskID) (runBtOut, error) {
				task, snapshot, err := s.Reports().Snapshot(ctx, in.TaskID, true)
				if err != nil {
					return runBtOut{}, devapi.ReportErr(err)
				}
				added, err := s.Sched.SubmitSnapshot(ctx, task, snapshot)
				if err != nil {
					return runBtOut{}, HttpFailure(err)
				}
				return runBtOut{ID: added.ID, Path: added.Path}, nil
			}),
		devapi.Pure(devapi.WriteMeta("run_backtest_grid", "/run_backtest_grid", "Queue a parameter grid of backtests", op.Run), s.runGrid),
	}
}

func (s *Handlers) runGrid(ctx context.Context, in btGridIn) (btGridOut, error) {
	dimensions, err := report.GridDimensions(in.Grid)
	if err != nil {
		return btGridOut{}, HttpFailure(err)
	}
	resolved, err := s.DraftSecrets.Resolve(op.PrincipalSameOrigin(ctx), in.Configs, in.Paths)
	if err != nil {
		return btGridOut{}, HttpFailure(err)
	}
	batchID, ids, err := s.Sched.SubmitGrid(ctx, sched.GridRequest{Configs: in.Configs, Paths: in.Paths, Separate: in.Separate, Grid: dimensions})
	var failure *fail.Error
	if errors.As(err, &failure) && resolved && failure.Field == sched.FieldConfigs {
		return btGridOut{}, devapi.BacktestDraftSubmitError(err)
	}
	if err != nil {
		return btGridOut{}, HttpFailure(err)
	}
	return btGridOut{BatchID: batchID, IDs: ids}, nil
}

// GetBacktestTask loads a backtest task row; a missing row or another mode is a 404.
func GetBacktestTask(ctx context.Context, qu *ormu.Queries, id int64) (*ormu.Task, error) {
	task, err := qu.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && task.Mode != tasks.ModeBacktest) {
		return nil, fiber.NewError(fiber.StatusNotFound, "backtest task not found")
	}
	return task, err
}

// BacktestSnapshot is the configuration a task ran with.
func (s *Handlers) BacktestSnapshot(task *ormu.Task) (string, error) {
	snapshot, err := s.Reports().Layout().Snapshot(task)
	return snapshot, devapi.ReportErr(err)
}

// GetBacktestBenchmark compares a backtest with buy-and-hold of a benchmark symbol.
func (s *Handlers) GetBacktestBenchmark(ctx context.Context, args benchmarkArgs) (map[string]any, error) {
	out, err := wresearch.BacktestBenchmark(ctx, s.Reports(), s.Data, s.DataDir(), args.TaskID, args.Symbol)
	return out, devapi.ReportErr(HttpFailure(err))
}

type benchmarkArgs struct {
	TaskID int64  `json:"task_id" query:"task_id" validate:"gt=0"`
	Symbol string `json:"symbol,omitempty" query:"symbol"`
}

// HttpFailure gives a workspace failure that carries an HTTP status the equivalent fiber error.
func HttpFailure(err error) error {
	var failure *fail.Error
	if errors.As(err, &failure) && failure.Status != 0 {
		return fiber.NewError(failure.Status, failure.Reason)
	}
	return err
}
