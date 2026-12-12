package dev

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"github.com/banbox/banbot/web/workspace/runcfg"
	"os"
	"path/filepath"
	"time"

	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

const (
	btStatusCancelled = tasks.StatusCancelled
	btCancelGrace     = 3 * time.Second
)

var errBacktestNotQueued = errors.New("backtest is no longer queued")

type btTaskID struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"gt=0"`
}

func getBacktestTask(ctx context.Context, qu *ormu.Queries, id int64) (*ormu.Task, error) {
	task, err := qu.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && task.Mode != "backtest") {
		return nil, fiber.NewError(fiber.StatusNotFound, "backtest task not found")
	}
	return task, err
}

func (s *DevServer) handleCancelBacktest(ctx context.Context, args btTaskID) (cancelOut, error) {
	if err := s.cancelBacktest(ctx, args.TaskID); err != nil {
		return cancelOut{}, err
	}
	return cancelOut{ID: args.TaskID, Status: btStatusCancelled, Stage: "cancelled", Terminal: true}, nil
}

func (s *DevServer) cancelBacktest(ctx context.Context, id int64) error {
	_, err := s.cancelResearchTask(ctx, id, "backtest")
	return err
}

// backtestSnapshot is the configuration a task ran with.
func (s *DevServer) backtestSnapshot(task *ormu.Task) (string, error) {
	snapshot, err := s.reports().Layout().Snapshot(task)
	return snapshot, reportErr(err)
}

func (s *DevServer) getBacktestSnapshot(ctx context.Context, args btSnapshotIn) (map[string]any, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	task, err := getBacktestTask(ctx, qu, args.TaskID)
	if err != nil {
		return nil, err
	}
	data := fiber.Map{"id": task.ID, "status": task.Status, "progress": task.Progress, "separate": report.Separate(task)}
	if args.Config {
		snapshot, err := s.backtestSnapshot(task)
		if err != nil {
			return nil, err
		}
		data["config"] = snapshot
	}
	return data, nil
}

type btSubmission = sched.Rerun

func (s *DevServer) handleRerunBacktest(ctx context.Context, args btTaskID) (runBtOut, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return runBtOut{}, connErr
	}
	task, err := getBacktestTask(ctx, qu, args.TaskID)
	conn.Close()
	if err != nil {
		return runBtOut{}, err
	}
	snapshot, err := s.backtestSnapshot(task)
	if err != nil {
		return runBtOut{}, err
	}
	tempDir, err := os.MkdirTemp("", "banbot-web-rerun-")
	if err != nil {
		return runBtOut{}, err
	}
	defer os.RemoveAll(tempDir)
	path := filepath.Join(tempDir, "config.yml")
	if err := os.WriteFile(path, []byte(snapshot), 0600); err != nil {
		return runBtOut{}, err
	}
	spec, cfg, _, err := s.loadBacktestRunSpec([]string{path})
	if err != nil {
		return runBtOut{}, fiber.NewError(fiber.StatusBadRequest, err.Error())
	}
	tasks, err := s.submitBtTasks(ctx, []btSubmission{{Spec: spec, Cfg: cfg, Raw: []byte(snapshot), Separate: report.Separate(task), Original: task.Args}})
	if err != nil {
		return runBtOut{}, err
	}
	return runBtOut{ID: tasks[0].ID, Path: tasks[0].Path}, nil
}

func (s *DevServer) submitBtTasks(ctx context.Context, submissions []btSubmission) ([]*ormu.Task, error) {
	return s.sched.SubmitReruns(ctx, submissions)
}

func (s *DevServer) handleRunBacktestGrid(ctx context.Context, args btGridIn) (btGridOut, error) {
	dimensions := make(map[string][]float64, len(args.Grid))
	for name, values := range args.Grid {
		numbers := make([]float64, len(values))
		for i, value := range values {
			if value == nil {
				return btGridOut{}, fiber.NewError(fiber.StatusBadRequest, fmt.Sprintf("grid parameter %q requires numeric values", name))
			}
			numbers[i] = *value
		}
		dimensions[name] = numbers
	}
	rows, err := report.ExpandGrid(dimensions)
	if err != nil {
		return btGridOut{}, fiber.NewError(fiber.StatusBadRequest, err.Error())
	}
	resolved, err := s.draftSecrets.Resolve(op.PrincipalSameOrigin(ctx), args.Configs, args.Paths)
	if err != nil {
		return btGridOut{}, httpFailure(err)
	}
	tempDir, paths, err := runcfg.Prepare(s.parsePath, args.Configs, args.Paths)
	if err != nil {
		if resolved {
			return btGridOut{}, backtestDraftSubmitError(err)
		}
		return btGridOut{}, fiber.NewError(fiber.StatusBadRequest, err.Error())
	}
	defer os.RemoveAll(tempDir)
	_, _, raw, err := s.loadBacktestRunSpec(paths)
	if err != nil {
		if resolved {
			return btGridOut{}, backtestDraftSubmitError(err)
		}
		return btGridOut{}, fiber.NewError(fiber.StatusBadRequest, err.Error())
	}
	overridePath := filepath.Join(tempDir, "grid.yml")
	batchID := rand.Text()
	submissions := make([]btSubmission, 0, len(rows))
	for i, row := range rows {
		candidate, err := report.GridYAML(raw, row)
		if err != nil {
			return btGridOut{}, fiber.NewError(fiber.StatusBadRequest, err.Error())
		}
		if err := os.WriteFile(overridePath, candidate, 0600); err != nil {
			return btGridOut{}, err
		}
		spec, cfg, effective, err := s.loadBacktestRunSpec([]string{overridePath})
		if err != nil {
			if resolved {
				return btGridOut{}, backtestDraftSubmitError(err)
			}
			return btGridOut{}, fiber.NewError(fiber.StatusBadRequest, fmt.Sprintf("grid combination %d: %v", i+1, err))
		}
		submissions = append(submissions, btSubmission{Spec: spec, Cfg: cfg, Raw: effective, Separate: args.Separate,
			Batch: report.BatchInfo{BatchID: batchID, BatchSize: len(rows), BatchParams: row}})
	}
	tasks, err := s.submitBtTasks(ctx, submissions)
	if err != nil {
		return btGridOut{}, err
	}
	ids := make([]int64, len(tasks))
	for i, task := range tasks {
		ids[i] = task.ID
	}
	return btGridOut{BatchID: batchID, IDs: ids}, nil
}

func (s *DevServer) getBacktestBatch(ctx context.Context, in btBatchIn) (btBatchOut, error) {
	batchID := in.BatchID
	if batchID == "" {
		return btBatchOut{}, fiber.NewError(fiber.StatusBadRequest, "batch_id is required")
	}
	_, conn, connErr := s.Conn()
	if connErr != nil {
		return btBatchOut{}, connErr
	}
	defer conn.Close()
	rows, err := conn.QueryContext(ctx, `SELECT id FROM task WHERE mode='backtest'
		AND CASE WHEN json_valid(info) THEN json_extract(info, '$.batchId') END = ? ORDER BY id LIMIT ?`, batchID, report.GridLimit)
	if err != nil {
		return btBatchOut{}, err
	}
	defer rows.Close()
	ids := make([]int64, 0)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return btBatchOut{}, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return btBatchOut{}, err
	}
	return btBatchOut{IDs: ids}, nil
}

func (s *DevServer) getCompareMetrics(ctx context.Context, in btCompareIn) (*report.Comparison, error) {
	ids, err := report.ParseCompareIDs(in.IDs)
	if err != nil {
		return nil, reportErr(err)
	}
	return s.compareBacktests(ctx, ids)
}

func (s *DevServer) compareBacktests(ctx context.Context, ids []int64) (*report.Comparison, error) {
	comparison, err := s.reports().Compare(ctx, ids)
	return comparison, reportErr(err)
}
