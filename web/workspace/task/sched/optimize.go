package sched

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/pkg/childenv"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

// ResultsDir is the directory of an optimization task that holds the trial and window files.
const ResultsDir = "results"

// OptimizeLaunch is stored as the Args of an optimization task row.
type OptimizeLaunch struct {
	Settings opt.WorkbenchOptions `json:"settings"`
	Args     []string             `json:"args"`
	Expected int                  `json:"expected"`
}

// OptimizeDir resolves the directory of an optimization task below dataDir, rejecting stored paths
// that are not run-/key- task names and directories that are links.
func OptimizeDir(dataDir string, task *ormu.Task) (string, error) {
	if !tasks.ValidOptimizePath(task.Path) {
		return "", &Fault{Kind: ErrInvalid, Msg: "invalid optimization task path"}
	}
	base := filepath.Join(dataDir, tasks.ModeOptimize)
	dir := filepath.Join(base, task.Path)
	for _, path := range []string{base, dir} {
		if err := RealDir(path); err != nil {
			return "", err
		}
	}
	return dir, nil
}

// OptimizeTask loads an optimization row; other modes and missing rows are ErrNotFound faults.
func (s *Scheduler) OptimizeTask(ctx context.Context, id int64) (*ormu.Task, error) {
	qu, conn, err := s.deps.Conn()
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	task, taskErr := qu.GetTask(ctx, id)
	if errors.Is(taskErr, sql.ErrNoRows) || (taskErr == nil && task.Mode != tasks.ModeOptimize) {
		return nil, &Fault{Kind: ErrNotFound, Msg: "optimization task not found"}
	}
	if taskErr != nil {
		return nil, taskErr
	}
	return task, nil
}

// OptimizeJob describes an optimization to store: its effective configuration and launch plan.
type OptimizeJob struct {
	Config *config.Config
	// TaskPath is the idempotent directory name (key-...), or empty for a fresh run-... directory.
	TaskPath string
	// Raw is the effective configuration YAML written to the task directory.
	Raw    []byte
	Launch OptimizeLaunch
}

// EnqueueOptimize stores an optimization row and its task directory. A repeated TaskPath returns the
// existing row's ID.
func (s *Scheduler) EnqueueOptimize(ctx context.Context, job OptimizeJob) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	qu, conn, err := s.deps.Conn()
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	taskPath := job.TaskPath
	if taskPath != "" {
		found, err := qu.FindTasks(ctx, ormu.FindTasksParams{Mode: tasks.ModeOptimize, Path: taskPath, Limit: 1})
		if err != nil {
			return 0, err
		}
		if len(found) > 0 {
			return found[0].ID, nil
		}
	}
	dir := filepath.Join(s.deps.DataDir(), tasks.ModeOptimize)
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
		return 0, err
	}
	if err := RealDir(dir); err != nil {
		return 0, err
	}
	var outputDir string
	var ioErr error
	if taskPath == "" {
		outputDir, ioErr = os.MkdirTemp(dir, "run-")
		taskPath = filepath.Base(outputDir)
	} else {
		outputDir = filepath.Join(dir, taskPath)
		ioErr = os.Mkdir(outputDir, 0700)
	}
	if ioErr != nil {
		return 0, ioErr
	}
	accepted := false
	defer func() {
		if !accepted {
			_ = os.RemoveAll(outputDir)
		}
	}()
	stored, _, ioErr := config.SnapshotText(job.Raw)
	if ioErr != nil {
		return 0, ioErr
	}
	if ioErr = os.WriteFile(filepath.Join(outputDir, "config.yml"), stored, 0600); ioErr != nil {
		return 0, ioErr
	}
	if ioErr = os.Mkdir(filepath.Join(outputDir, ResultsDir), 0700); ioErr != nil {
		return 0, ioErr
	}
	encoded, ioErr := json.Marshal(job.Launch)
	if ioErr != nil {
		return 0, ioErr
	}
	cfg := job.Config
	task, taskErr := qu.AddTask(ctx, ormu.AddTaskParams{Mode: tasks.ModeOptimize, Path: taskPath, Args: string(encoded),
		Strats: strings.Join(cfg.Strats(), ","), Periods: strings.Join(cfg.RunTimeFrames(), ","), Pairs: cfg.ShowPairs(),
		CreateAt: btime.UTCStamp(), StartAt: cfg.TimeRange.StartMS, StopAt: cfg.TimeRange.EndMS, Status: ormu.BtStatusInit})
	if taskErr != nil {
		return 0, taskErr
	}
	accepted = true
	// the lock the caller holds also guards the map
	if !bytes.Equal(stored, job.Raw) {
		s.secrets[task.ID] = job.Raw
	}
	return task.ID, nil
}

// StartOptimize dispatches queued optimization rows until the context ends.
func (s *Scheduler) StartOptimize() {
	s.deps.Wg.Go(func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-s.deps.Ctx.Done():
				return
			case <-ticker.C:
				if err := s.dispatchOptimize(); err != nil && s.deps.Ctx.Err() == nil {
					s.logger().Error("schedule optimization", zap.Error(err))
				}
			}
		}
	})
}

func (s *Scheduler) dispatchOptimize() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// The backtest dispatcher checks capacity before reserving its slot.
	// Leave room for that single in-flight reservation.
	if len(s.running) >= MaxBacktests-1 {
		return nil
	}
	qu, conn, err := s.deps.Conn()
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx := s.deps.Ctx
	var id int64
	queryErr := conn.QueryRowContext(ctx, `SELECT id FROM task WHERE mode=? AND status=? ORDER BY id LIMIT 1`,
		tasks.ModeOptimize, ormu.BtStatusInit).Scan(&id)
	if errors.Is(queryErr, sql.ErrNoRows) {
		return nil
	}
	if queryErr != nil {
		return queryErr
	}
	task, taskErr := qu.GetTask(ctx, id)
	if taskErr != nil {
		return taskErr
	}
	lease, errLease := s.Acquire(id)
	if errors.Is(errLease, ErrExecuting) {
		return nil
	}
	if errLease != nil {
		return errLease
	}
	result, claimErr := conn.ExecContext(ctx, `UPDATE task SET status=?, progress=? WHERE id=? AND status=?`,
		ormu.BtStatusRunning, 0.01, id, ormu.BtStatusInit)
	if claimErr != nil {
		lease.Close()
		return claimErr
	}
	claimed, claimErr := result.RowsAffected()
	if claimErr != nil || claimed != 1 {
		lease.Close()
		return claimErr
	}
	// The nil entry owns a slot until the process starts or setup fails.
	s.running[id] = nil
	s.deps.Wg.Go(func() {
		defer lease.Close()
		s.finishOptimize(id, s.runOptimize(task, lease))
	})
	return nil
}

func (s *Scheduler) runOptimize(task *ormu.Task, lease *Lease) error {
	var launch OptimizeLaunch
	if err := json.Unmarshal([]byte(task.Args), &launch); err != nil {
		return err
	}
	dir, err := OptimizeDir(s.deps.DataDir(), task)
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd, err := s.optimizeCommand(exe, dir, launch)
	if err != nil {
		return err
	}
	done, err := childenv.Isolate(cmd, cmd.Env)
	if err != nil {
		return err
	}
	defer done()
	configPath, cleanup, err := s.runConfig(task.ID, filepath.Join(dir, "config.yml"))
	if err != nil {
		return err
	}
	defer cleanup()
	if configPath != "" {
		replaceConfigArg(cmd.Args, configPath)
	}
	log, err := os.OpenFile(filepath.Join(dir, "command.log"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer log.Close()
	cmd.Stdout, cmd.Stderr = log, log
	lease.Attach(cmd)
	if err := s.startOptimizeCommand(task.ID, cmd); err != nil {
		return err
	}
	if err := cmd.Wait(); err != nil {
		if out, readErr := tailFile(log.Name(), tasks.LogLimit); readErr == nil {
			return withReason(err, out)
		}
		return err
	}
	return nil
}

// tailFile returns up to limit bytes from the end of a file.
func tailFile(path string, limit int64) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	if info, err := f.Stat(); err == nil && info.Size() > limit {
		if _, err := f.Seek(-limit, io.SeekEnd); err != nil {
			return "", err
		}
	}
	data, err := io.ReadAll(io.LimitReader(f, limit))
	return string(data), err
}

// WorkbenchSpecFile is the file of an optimization task directory that holds its workbench settings.
const WorkbenchSpecFile = "workbench.json"

// OptimizeArgv is the complete argument list of an optimization worker: the stored arguments, the task's
// configuration and results paths, and `--workbench-spec @file` naming the settings file it writes to dir.
func OptimizeArgv(dir string, launch OptimizeLaunch) ([]string, error) {
	results := filepath.Join(dir, ResultsDir)
	args, err := tasks.OptimizeRunArgs(launch.Args, filepath.Join(dir, "config.yml"), results)
	if err != nil {
		return nil, err
	}
	launch.Settings.Dir = results
	settings, err := json.Marshal(launch.Settings)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	specPath := filepath.Join(dir, WorkbenchSpecFile)
	if err := os.WriteFile(specPath, settings, 0600); err != nil {
		return nil, err
	}
	return append(args, "--workbench-spec", "@"+specPath), nil
}

func (s *Scheduler) optimizeCommand(exe, dir string, launch OptimizeLaunch) (*exec.Cmd, error) {
	args, err := OptimizeArgv(dir, launch)
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(s.deps.Ctx, exe, args...)
	childenv.Exact(cmd, s.strategyEnv(cmd.Args))
	ConfigureProcessTree(cmd)
	return cmd, nil
}

func (s *Scheduler) startOptimizeCommand(id int64, cmd *exec.Cmd) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, err := s.OptimizeTask(s.deps.Ctx, id)
	if err != nil {
		return err
	}
	if task.Status != ormu.BtStatusRunning {
		return context.Canceled
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	s.running[id] = cmd
	return nil
}

func (s *Scheduler) finishOptimize(id int64, runErr error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.running, id)
	_, conn, connErr := s.deps.Conn()
	if connErr != nil {
		s.logger().Error("finish optimization", zap.Error(connErr))
		return
	}
	defer conn.Close()
	status, message := ormu.BtStatusDone, ""
	if runErr != nil {
		status, message = ormu.BtStatusFail, tasks.SafeText(runErr.Error())
	}
	_, err := conn.Exec(`UPDATE task SET status=?, progress=1, info=? WHERE id=? AND mode=? AND status=?`,
		status, message, id, tasks.ModeOptimize, ormu.BtStatusRunning)
	if err != nil {
		s.logger().Error("finish optimization", zap.Int64("task", id), zap.Error(err))
	}
}
