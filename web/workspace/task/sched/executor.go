package sched

import (
	"context"
	"errors"
	"fmt"

	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"go.uber.org/zap"
)

// ErrNotInProcess is returned by an Executor that cannot run a task itself (a factor back-test, a process
// environment that differs from the workspace); the scheduler then runs the task as a child process.
var ErrNotInProcess = errors.New("backtest cannot run in-process")

// Executor runs the queued backtests of a workspace inside the server process. The scheduler owns the queue, the
// task row, the lease, progress persistence and cancellation; the executor only runs the back-test described by
// the task's stored command line (task.Args, the `backtest` subcommand flags) and reports the progress (0..1).
// Run must stop when ctx ends. A nil Deps.Executor, the default, keeps the child-process backend.
type Executor interface {
	Run(ctx context.Context, task *ormu.Task, progress func(float64)) error
}

// runInProcess runs the task through the Executor. handled=false means the executor refused the task
// (ErrNotInProcess) before it touched anything, so the caller runs the child-process backend instead.
func (s *Scheduler) runInProcess(task *ormu.Task) (handled bool, err error) {
	ctx, cancel := context.WithCancel(s.deps.Ctx)
	defer cancel()
	s.logger().Info("start backtest in-process", zap.Int64("id", task.ID), zap.String("args", task.Args))
	if err := s.startClaim(task.ID, cancel); err != nil {
		return true, err
	}
	defer s.dropCancel(task.ID)
	err = s.safeRun(ctx, task)
	if errors.Is(err, ErrNotInProcess) {
		s.unclaim(task.ID)
		return false, nil
	}
	if err != nil {
		tasks.RecordFailureLog(s.deps.DataDir(), task, err.Error())
		s.logger().Error("run backtest failed", zap.Int64("task", task.ID), zap.String("args", task.Args),
			zap.String("path", task.Path), zap.Error(err))
		return true, err
	}
	s.logger().Info("done backtest", zap.Int64("id", task.ID), zap.String("args", task.Args))
	return true, nil
}

// safeRun turns a panic of the in-process run into an error: it must not take the server down.
func (s *Scheduler) safeRun(ctx context.Context, task *ormu.Task) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("backtest panic: %v", recovered)
		}
	}()
	return s.deps.Executor.Run(ctx, task, func(value float64) {
		if err := s.storeProgressValue(task.ID, value); err != nil {
			s.logger().Error("handle progress failed", zap.Error(err))
		}
	})
}

func (s *Scheduler) storeProgressValue(taskID int64, value float64) error {
	s.deps.Progress(taskID, value)
	return s.storeProgress(taskID, value)
}

// startClaim moves the row to running (see start) and registers the cancel function of the run.
func (s *Scheduler) startClaim(taskID int64, cancel context.CancelFunc) error {
	if err := s.start(nil, taskID); err != nil {
		return err
	}
	s.mu.Lock()
	s.cancels[taskID] = cancel
	s.mu.Unlock()
	return nil
}

func (s *Scheduler) dropCancel(taskID int64) {
	s.mu.Lock()
	delete(s.cancels, taskID)
	s.mu.Unlock()
}

// unclaim returns a row the executor refused to the queue state so the process backend can claim it.
func (s *Scheduler) unclaim(taskID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, conn, err := s.deps.Conn()
	if err != nil {
		return
	}
	defer conn.Close()
	_, _ = conn.Exec(`UPDATE task SET status=? WHERE id=? AND mode='backtest' AND status=?`, ormu.BtStatusInit, taskID, ormu.BtStatusRunning)
	delete(s.cancels, taskID)
	delete(s.cache, taskID)
	s.running[taskID] = nil
}
