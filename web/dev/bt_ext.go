package dev

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/banbox/banbot/web/workspace/runcfg"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/utils"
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

type btSubmission struct {
	spec     *config.RunSpec
	cfg      *config.Config
	raw      []byte
	separate bool
	original string
	batch    report.BatchInfo
}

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
	tasks, err := s.submitBtTasks(ctx, []btSubmission{{spec: spec, cfg: cfg, raw: []byte(snapshot), separate: report.Separate(task), original: task.Args}})
	if err != nil {
		return runBtOut{}, err
	}
	return runBtOut{ID: tasks[0].ID, Path: tasks[0].Path}, nil
}

func (s *DevServer) submitBtTasks(ctx context.Context, submissions []btSubmission) ([]*ormu.Task, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	params := make([]ormu.AddTaskParams, 0, len(submissions))
	var reserved []string
	committed := false
	defer func() {
		if !committed {
			for _, path := range reserved {
				_ = os.RemoveAll(path)
			}
		}
	}()
	for _, item := range submissions {
		root := s.BacktestDir()
		absPath, err := config.AllocateOutputDir(filepath.Join(root, utils.MD5(item.raw)[:10]))
		if err != nil {
			return nil, err
		}
		reserved = append(reserved, absPath)
		path := filepath.Base(absPath)
		btPath := "$backtest/" + path
		args, err := tasks.RerunArgs(item.original, btPath, report.BacktestArgs(item.spec, btPath, item.separate))
		if err != nil {
			return nil, err
		}
		if err := config.WriteConfigAtomic(filepath.Join(absPath, "config.yml"), nil, item.raw); err != nil {
			return nil, err
		}
		p := ormu.AddTaskParams{Mode: "backtest", Path: path, Args: args, Config: string(item.raw),
			Strats: strings.Join(item.cfg.Strats(), ","), Periods: strings.Join(item.cfg.RunTimeFrames(), ","),
			Pairs: item.cfg.ShowPairs(), CreateAt: btime.UTCStamp(), Status: ormu.BtStatusInit}
		if item.cfg.TimeRange != nil {
			p.StartAt, p.StopAt = item.cfg.TimeRange.StartMS, item.cfg.TimeRange.EndMS
		}
		if item.batch.BatchID != "" {
			info, err := json.Marshal(item.batch)
			if err != nil {
				return nil, err
			}
			p.Info = string(info)
		}
		params = append(params, p)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	tasks := make([]*ormu.Task, 0, len(params))
	txQueries := qu.WithTx(tx)
	for _, p := range params {
		task, err := txQueries.AddTask(ctx, p)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	for _, task := range tasks {
		select {
		case s.notify <- task:
		case <-s.ctx.Done():
			return tasks, nil
		}
	}
	return tasks, nil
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
	resolved, err := s.draftSecrets.resolve(op.PrincipalSameOrigin(ctx), args.Configs, args.Paths)
	if err != nil {
		return btGridOut{}, err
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
		submissions = append(submissions, btSubmission{spec: spec, cfg: cfg, raw: effective, separate: args.Separate,
			batch: report.BatchInfo{BatchID: batchID, BatchSize: len(rows), BatchParams: row}})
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
