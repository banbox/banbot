package sched

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"go.uber.org/zap"
)

// Cancel marks a queued or running backtest or optimization cancelled and stops its process. An
// empty mode permits both research task types; a task already cancelled is returned unchanged.
// Failures are *Fault values (ErrNotFound, ErrConflict).
func (s *Scheduler) Cancel(ctx context.Context, id int64, mode string) (*ormu.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	qu, conn, connErr := s.deps.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	task, err := qu.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || err == nil &&
		((mode != "" && task.Mode != mode) || (task.Mode != tasks.ModeBacktest && task.Mode != tasks.ModeOptimize)) {
		return nil, &Fault{Kind: ErrNotFound, Msg: "cancellable research task not found"}
	}
	if err != nil {
		return nil, err
	}
	if task.Status == tasks.StatusCancelled {
		return task, nil
	}
	if !s.CanCancel(task) {
		return nil, &Fault{Kind: ErrConflict, Msg: "task is not queued or running on this server"}
	}
	if mode == "" {
		if err := tasks.EnsureStatusLog(ctx, conn.DB); err != nil {
			return nil, err
		}
	}
	cmd := s.running[id]
	info := task.Info
	if task.Mode == tasks.ModeBacktest {
		info = s.deps.Annotate(task, "")
	}
	result, err := conn.ExecContext(ctx, `UPDATE task SET status=?, info=? WHERE id=? AND mode=? AND status=?`,
		tasks.StatusCancelled, info, id, task.Mode, task.Status)
	if err != nil {
		return nil, err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if changed == 0 {
		current, err := qu.GetTask(ctx, id)
		if err == nil && current.Mode == task.Mode && current.Status == tasks.StatusCancelled {
			return current, nil
		}
		if err != nil {
			return nil, err
		}
		return nil, &Fault{Kind: ErrConflict, Msg: "task status changed"}
	}
	task.Status, task.Info = tasks.StatusCancelled, info
	if cmd == nil {
		if stop := s.cancels[id]; stop != nil {
			stop()
		}
		return task, nil
	}
	if task.Mode == tasks.ModeOptimize {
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
	s.cache[id].forceKill = time.AfterFunc(CancelGrace, func() {
		if err := process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			s.logger().Error("kill cancelled backtest", zap.Int64("task", id), zap.Error(err))
		}
	})
	return task, nil
}
