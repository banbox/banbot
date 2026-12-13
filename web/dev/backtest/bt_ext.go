package backtest

import (
	"context"
	"database/sql"
	"errors"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/gofiber/fiber/v2"
)

type BtTaskID struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"gt=0"`
}

// GetBacktestTask loads a backtest task row; a missing row or another mode is a 404.
func GetBacktestTask(ctx context.Context, qu *ormu.Queries, id int64) (*ormu.Task, error) {
	task, err := qu.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && task.Mode != tasks.ModeBacktest) {
		return nil, fiber.NewError(fiber.StatusNotFound, "backtest task not found")
	}
	return task, err
}

// withDB runs f with a task database connection that is closed afterwards.
func withDB[T any](s *Handlers, f func(*ormu.Queries, *sqlitex.TrackedDB) (T, error)) (T, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		var zero T
		return zero, connErr
	}
	defer conn.Close()
	return f(qu, conn)
}

func (s *Handlers) handleCancelBacktest(ctx context.Context, args BtTaskID) (common.CancelOut, error) {
	if _, err := s.CancelResearchTask(ctx, args.TaskID, "backtest"); err != nil {
		return common.CancelOut{}, err
	}
	return common.CancelOut{ID: args.TaskID, Status: tasks.StatusCancelled, Stage: "cancelled", Terminal: true}, nil
}

// BacktestSnapshot is the configuration a task ran with.
func (s *Handlers) BacktestSnapshot(task *ormu.Task) (string, error) {
	snapshot, err := s.Reports().Layout().Snapshot(task)
	return snapshot, devapi.ReportErr(err)
}

func (s *Handlers) getBacktestSnapshot(ctx context.Context, args btSnapshotIn) (map[string]any, error) {
	task, snapshot, err := s.Reports().Snapshot(ctx, args.TaskID, args.Config)
	if err != nil {
		return nil, devapi.ReportErr(err)
	}
	data := fiber.Map{"id": task.ID, "status": task.Status, "progress": task.Progress, "separate": report.Separate(task)}
	if args.Config {
		data["config"] = snapshot
	}
	return data, nil
}

func (s *Handlers) handleRerunBacktest(ctx context.Context, args BtTaskID) (runBtOut, error) {
	task, snapshot, err := s.Reports().Snapshot(ctx, args.TaskID, true)
	if err != nil {
		return runBtOut{}, devapi.ReportErr(err)
	}
	added, err := s.Sched.SubmitSnapshot(ctx, task, snapshot)
	if err != nil {
		return runBtOut{}, HttpFailure(err)
	}
	return runBtOut{ID: added.ID, Path: added.Path}, nil
}

func (s *Handlers) handleRunBacktestGrid(ctx context.Context, args btGridIn) (btGridOut, error) {
	dimensions, err := report.GridDimensions(args.Grid)
	if err != nil {
		return btGridOut{}, HttpFailure(err)
	}
	resolved, err := s.DraftSecrets.Resolve(op.PrincipalSameOrigin(ctx), args.Configs, args.Paths)
	if err != nil {
		return btGridOut{}, HttpFailure(err)
	}
	batchID, ids, err := s.Sched.SubmitGrid(ctx, sched.GridRequest{Configs: args.Configs, Paths: args.Paths, Separate: args.Separate, Grid: dimensions})
	if failure := asFailure(err); failure != nil && resolved && failure.Field == sched.FieldConfigs {
		return btGridOut{}, devapi.BacktestDraftSubmitError(err)
	}
	if err != nil {
		return btGridOut{}, HttpFailure(err)
	}
	return btGridOut{BatchID: batchID, IDs: ids}, nil
}

func (s *Handlers) getBacktestBatch(ctx context.Context, in btBatchIn) (btBatchOut, error) {
	ids, err := withDB(s, func(_ *ormu.Queries, conn *sqlitex.TrackedDB) ([]int64, error) {
		return report.BatchTaskIDs(ctx, conn, in.BatchID)
	})
	return btBatchOut{IDs: ids}, err
}

func (s *Handlers) getCompareMetrics(ctx context.Context, in btCompareIn) (*report.Comparison, error) {
	ids, err := report.ParseCompareIDs(in.IDs)
	if err != nil {
		return nil, devapi.ReportErr(err)
	}
	return s.CompareBacktests(ctx, ids)
}

func (s *Handlers) CompareBacktests(ctx context.Context, ids []int64) (*report.Comparison, error) {
	comparison, err := s.Reports().Compare(ctx, ids)
	return comparison, devapi.ReportErr(err)
}
