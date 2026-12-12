package dev

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	tasks "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/orm/ormu"
	"go.uber.org/zap"
)

const (
	btStatusInterrupted  = tasks.StatusInterrupted
	recoverableTaskModes = "('data_download','data_import','backtest','optimize','script_run')"
	taskExecutionDir     = ".dev-task-executions"
)

var errTaskExecuting = errors.New("task has a live executor")

type taskExecution struct {
	root *os.Root
	file *os.File
	name string
}

func (s *DevServer) acquireTaskExecution(id int64) (*taskExecution, error) {
	dir := filepath.Join(s.DataDir(), taskExecutionDir)
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	if err := optimizeRealDir(dir); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	name := strconv.FormatInt(id, 10) + ".lock"
	file, err := lockTaskExecution(root, name)
	if err != nil {
		root.Close()
		return nil, err
	}
	return &taskExecution{root: root, file: file, name: name}, nil
}

func (l *taskExecution) close() {
	// A running row is never published before its owner holds this lock, and
	// a task ID is never restarted. A replacement receives a new task ID.
	_ = l.root.Remove(l.name)
	_ = l.file.Close()
	_ = l.root.Close()
}

// Insert the task and acquire its execution lock before the transaction
// publishes the ID. MCP submissions also commit their idempotency record here.
func (s *DevServer) insertMaintenanceTask(ctx context.Context, tx *sql.Tx, params ormu.AddTaskParams, commit func(int64) error) (*ormu.Task, *taskExecution, error) {
	task, err := ormu.New(tx).AddTask(ctx, params)
	if err != nil {
		return nil, nil, err
	}
	lease, err := s.acquireTaskExecution(task.ID)
	if err != nil {
		return nil, nil, err
	}
	if err := commit(task.ID); err != nil {
		lease.close()
		return nil, nil, err
	}
	return task, lease, nil
}

// RecoverTaskExecutions runs before HTTP or stdio accepts requests. A live
// subprocess can retain the lock after its supervisor exits, so recheck rows
// that were still owned at startup until their owners finish.
func (s *DevServer) RecoverTaskExecutions() error {
	if s.setupOnly || s.DataDir() == "" {
		return nil
	}
	active, err := s.recoverTaskExecutions(s.ctx, nil)
	if err != nil || len(active) == 0 {
		return err
	}
	s.wg.Go(func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for len(active) > 0 {
			select {
			case <-s.ctx.Done():
				return
			case <-ticker.C:
			}
			next, err := s.recoverTaskExecutions(s.ctx, active)
			if err != nil {
				if s.ctx.Err() == nil {
					s.logger().Warn("recheck task execution", zap.Error(err))
				}
				continue
			}
			active = next
		}
	})
	return nil
}

func (s *DevServer) recoverTaskExecutions(ctx context.Context, active []int64) ([]int64, error) {
	_, conn, openErr := s.Conn()
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Close()
	if err := ensureMCPTaskStatus(ctx, conn.DB); err != nil {
		return nil, err
	}
	if active == nil {
		rows, err := conn.QueryContext(ctx, `SELECT id FROM task WHERE status=? AND mode IN `+recoverableTaskModes, ormu.BtStatusRunning)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return nil, err
			}
			active = append(active, id)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	var pending []int64
	for _, id := range active {
		lease, err := s.acquireTaskExecution(id)
		if errors.Is(err, errTaskExecuting) {
			pending = append(pending, id)
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("check task %d executor: %w", id, err)
		}
		_, err = conn.ExecContext(ctx, `UPDATE task SET status=? WHERE id=? AND status=? AND mode IN `+recoverableTaskModes,
			btStatusInterrupted, id, ormu.BtStatusRunning)
		lease.close()
		if err != nil {
			return nil, err
		}
	}
	return pending, nil
}
