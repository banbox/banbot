package sched

import (
	"context"
	"errors"
	"fmt"

	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/pkg/childenv"
	"github.com/banbox/banbot/pkg/sysx"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"go.uber.org/zap"
)

// ErrNotQueued marks a backtest row that was cancelled or taken before its process started.
var ErrNotQueued = errors.New("backtest is no longer queued")

// execute runs one queued backtest as a child process of the current executable and stores its result.
func (s *Scheduler) execute(task *ormu.Task) {
	defer func() {
		s.mu.Lock()
		if info := s.cache[task.ID]; info != nil && info.forceKill != nil {
			info.forceKill.Stop()
		}
		delete(s.cache, task.ID)
		delete(s.running, task.ID)
		s.mu.Unlock()
		s.deps.Wg.Done()
	}()

	lease := s.takeHeld(task.ID)
	if lease == nil {
		var err error
		if lease, err = s.Acquire(task.ID); err != nil {
			if !errors.Is(err, ErrExecuting) {
				s.logger().Error("lock backtest execution", zap.Int64("task_id", task.ID), zap.Error(err))
			}
			return
		}
	}
	defer lease.Close()

	run, cleanup, err := s.runTask(task)
	if err != nil {
		s.logger().Error("prepare backtest config", zap.Int64("task_id", task.ID), zap.Error(err))
		s.Finish(task, err)
		return
	}
	defer cleanup()
	if s.deps.Executor != nil {
		started := time.Now()
		handled, runErr := s.runInProcess(run)
		if handled {
			s.Finish(task, runErr, time.Since(started))
			s.deps.Progress(task.ID, 1)
			return
		}
	}
	exePath, err := os.Executable()
	if err != nil {
		s.logger().Error("get executable path failed", zap.Error(err))
		s.Finish(task, err)
		return
	}
	cmd := exec.CommandContext(s.deps.Ctx, exePath, workerArgs(run.Args)...)
	done, err := childenv.Isolate(cmd, s.strategyEnv(cmd.Args))
	if err != nil {
		s.logger().Error("prepare backtest process failed", zap.Error(err))
		s.Finish(task, err)
		return
	}
	defer done()
	lease.Attach(cmd)

	started := time.Now()
	err = s.Run(cmd, task)
	s.Finish(task, err, time.Since(started))
	s.deps.Progress(task.ID, 1)
}

// workerArgs is the command line of the child that runs the stored task arguments. The server keeps working on
// the stored instrument master when the exchange is unreachable, so the child is told to do the same.
func workerArgs(taskArgs string) []string {
	return append([]string{"backtest", "--offline-fallback"}, strings.Split(taskArgs, " ")...)
}

// start moves the row to running and starts the process under the lock, so a concurrent
// cancellation either sees the row queued (and wins) or sees the live process.
func (s *Scheduler) start(cmd *exec.Cmd, taskID int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, conn, connErr := s.deps.Conn()
	if connErr != nil {
		return connErr
	}
	defer conn.Close()
	res, err := conn.Exec(`UPDATE task SET status=? WHERE id=? AND mode='backtest' AND status=?`, ormu.BtStatusRunning, taskID, ormu.BtStatusInit)
	if err != nil {
		return err
	}
	count, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return ErrNotQueued
	}
	if cmd != nil {
		if err := cmd.Start(); err != nil {
			return err
		}
	}
	s.running[taskID] = cmd
	s.cache[taskID] = &progressCache{lastWrite: time.Now()}
	return nil
}

// Run starts cmd, consumes its output (progress lines are published, the rest is kept for the
// failure log) and waits for it to exit.
func (s *Scheduler) Run(cmd *exec.Cmd, task *ormu.Task) error {
	stdOut, err := cmd.StdoutPipe()
	if err != nil {
		s.logger().Error("get stdout failed", zap.Error(err))
		return err
	}
	defer stdOut.Close()
	stdErr, err := cmd.StderrPipe()
	if err != nil {
		s.logger().Error("get stderr failed", zap.Error(err))
		return err
	}
	defer stdErr.Close()

	s.logger().Info("start backtest", zap.Int64("id", task.ID), zap.String("args", task.Args))
	if err := s.start(cmd, task.ID); err != nil {
		return err
	}

	var b strings.Builder
	// Stdout and stderr are consumed concurrently. strings.Builder is not safe for concurrent
	// writes, so the critical section is limited to the two append operations.
	var outputMu sync.Mutex
	var wg sync.WaitGroup
	wg.Add(2)
	goroutine.Detached("sched.Scheduler.Run", func() {
		defer wg.Done()
		scanner := sysx.ReadScanner(stdOut)
		const prefix = "uiPrg: "
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, prefix) {
				if err := s.handleProgress(line[len(prefix):], task.ID); err != nil {
					s.logger().Error("handle progress failed", zap.Error(err))
				}
				continue
			}
			outputMu.Lock()
			b.WriteString(line)
			b.WriteString("\n")
			outputMu.Unlock()
		}
		if err := scanner.Err(); err != nil {
			s.logger().Error("stdout scanner error", zap.Error(err))
		}
	})
	goroutine.Detached("sched.Scheduler.Run#2", func() {
		defer wg.Done()
		scanner := sysx.ReadScanner(stdErr)
		for scanner.Scan() {
			outputMu.Lock()
			b.WriteString(scanner.Text())
			b.WriteString("\n")
			outputMu.Unlock()
		}
		if err := scanner.Err(); err != nil {
			s.logger().Error("stderr scanner error", zap.Error(err))
		}
	})
	wg.Wait()

	if err := cmd.Wait(); err != nil {
		tasks.RecordFailureLog(s.deps.DataDir(), task, b.String())
		s.logger().Error("run backtest failed", zap.Int64("task", task.ID), zap.String("args", task.Args),
			zap.String("path", task.Path), zap.String("output", b.String()), zap.Error(err))
		return withReason(err, b.String())
	}
	s.logger().Info("done backtest", zap.Int64("id", task.ID), zap.String("args", task.Args))
	return nil
}

// withReason adds the error the worker printed to its exit status.
func withReason(err error, output string) error {
	if reason := tasks.FailureReason(output); reason != "" {
		return fmt.Errorf("%w: %s", err, reason)
	}
	return err
}

func (s *Scheduler) handleProgress(text string, taskID int64) error {
	value, err := strconv.ParseFloat(text, 64)
	if err != nil {
		s.logger().Warn("invalid progress", zap.String("progress", text))
		return err
	}
	s.deps.Progress(taskID, value)
	return s.storeProgress(taskID, value)
}

// storeProgress writes the progress column at most once per ProgressWriteInterval per task.
func (s *Scheduler) storeProgress(taskID int64, progress float64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cached := s.cache[taskID]
	now := time.Now()
	if cached == nil || cached.forceKill != nil || now.Sub(cached.lastWrite) < ProgressWriteInterval {
		return nil
	}
	_, conn, err := s.deps.Conn()
	if err != nil {
		return err
	}
	defer conn.Close()
	_, updateErr := conn.Exec(`UPDATE task SET progress=? WHERE id=? AND status=?`, progress, taskID, ormu.BtStatusRunning)
	if updateErr == nil {
		cached.lastWrite = now
	}
	return updateErr
}

// Finish stores the outcome of a backtest process: failure text, or the collected report summary.
// A row that was cancelled or finished meanwhile keeps its state.
func (s *Scheduler) Finish(task *ormu.Task, runErr error, elapsed ...time.Duration) {
	if errors.Is(runErr, ErrNotQueued) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	qu, conn, connErr := s.deps.Conn()
	if connErr != nil {
		s.logger().Error("get dev conn fail", zap.Error(connErr))
		return
	}
	defer conn.Close()
	ctx := context.Background()
	current, queryErr := qu.GetTask(ctx, task.ID)
	if queryErr != nil || (current.Status != ormu.BtStatusRunning && current.Status != ormu.BtStatusInit) {
		return
	}
	fail := func(cause error) {
		if err := qu.UpdateTask(ctx, ormu.UpdateTaskParams{Status: int64(ormu.BtStatusFail), Progress: 1,
			Info: s.deps.Annotate(current, tasks.SafeText(cause.Error())), ID: task.ID}); err != nil {
			s.logger().Error("update failed backtest task status fail", zap.Error(err))
		}
	}
	if runErr != nil {
		fail(runErr)
		return
	}
	result, err := s.deps.Collect(s.deps.BacktestDir(), current.Path)
	if err != nil {
		s.logger().Error("collect backtest task failed", zap.Error(err))
		fail(err)
		return
	}
	if result == nil {
		result = &ormu.Task{Status: ormu.BtStatusFail}
	}
	if result.Status < ormu.BtStatusDone {
		result.Status = ormu.BtStatusDone
	}
	info := s.deps.Annotate(current, result.Info)
	if len(elapsed) > 0 && result.Status == ormu.BtStatusDone {
		info = s.deps.Stamp(info, elapsed[0])
	}
	if err := qu.UpdateTask(ctx, ormu.UpdateTaskParams{
		Status: result.Status, Progress: 1, OrderNum: result.OrderNum, ProfitRate: result.ProfitRate, WinRate: result.WinRate,
		MaxDrawdown: result.MaxDrawdown, Sharpe: result.Sharpe, Info: info, ID: task.ID,
	}); err != nil {
		s.logger().Error("update task status failed", zap.Error(err))
	}
}

// strategyEnv is the environment of a process that runs strategy code (pkg/childenv): the names the operator's
// configuration refers to, and the directories of this workbench.
func (s *Scheduler) strategyEnv(args []string) []string {
	data := s.deps.DataDir()
	return childenv.Set(childenv.Strategy(childenv.ConfigRefs(data, args...)...), "BanDataDir="+data, "BanStratDir="+s.deps.StrategyDir())
}
