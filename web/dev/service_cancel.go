package dev

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

// Caller holds taskMu so the same state check governs discovery and cancellation.
func (s *DevServer) canCancelResearchTask(task *ormu.Task) bool {
	_, owned := s.runningBtTasks[task.ID]
	return task.Status == ormu.BtStatusInit || (task.Status == ormu.BtStatusRunning && owned)
}

// An empty mode permits both cancellable research task types.
func (s *DevServer) cancelResearchTask(ctx context.Context, id int64, mode string) (*ormu.Task, error) {
	s.taskMu.Lock()
	defer s.taskMu.Unlock()

	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	task, err := qu.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || err == nil &&
		((mode != "" && task.Mode != mode) || (task.Mode != "backtest" && task.Mode != optimizeMode)) {
		return nil, fiber.NewError(fiber.StatusNotFound, "cancellable research task not found")
	}
	if err != nil {
		return nil, err
	}
	if task.Status == btStatusCancelled {
		return task, nil
	}
	if !s.canCancelResearchTask(task) {
		return nil, fiber.NewError(fiber.StatusConflict, "task is not queued or running on this server")
	}
	if mode == "" {
		if err := ensureMCPTaskStatus(ctx, conn.DB); err != nil {
			return nil, err
		}
	}
	cmd := s.runningBtTasks[id]
	info := task.Info
	if task.Mode == "backtest" {
		info = report.WithBatch(task, "")
	}
	result, err := conn.ExecContext(ctx, `UPDATE task SET status=?, info=? WHERE id=? AND mode=? AND status=?`,
		btStatusCancelled, info, id, task.Mode, task.Status)
	if err != nil {
		return nil, err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if changed == 0 {
		current, err := qu.GetTask(ctx, id)
		if err == nil && current.Mode == task.Mode && current.Status == btStatusCancelled {
			return current, nil
		}
		if err != nil {
			return nil, err
		}
		return nil, fiber.NewError(fiber.StatusConflict, "task status changed")
	}
	task.Status, task.Info = btStatusCancelled, info
	if cmd == nil {
		return task, nil
	}
	if task.Mode == optimizeMode {
		// Use the configured process-tree terminator, also used on shutdown.
		if err := cmd.Cancel(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			s.logger().Error("terminate cancelled optimization", zap.Int64("task", id), zap.Error(err))
		}
		return task, nil
	}
	process := cmd.Process
	if err := process.Signal(os.Interrupt); err != nil && !errors.Is(err, os.ErrProcessDone) {
		s.logger().Debug("interrupt backtest", zap.Int64("task", id), zap.Error(err))
	}
	s.taskStatusCache[id].forceKill = time.AfterFunc(btCancelGrace, func() {
		if err := process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			s.logger().Error("kill cancelled backtest", zap.Int64("task", id), zap.Error(err))
		}
	})
	return task, nil
}
