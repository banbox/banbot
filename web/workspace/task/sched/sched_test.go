package sched

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

func testScheduler(t *testing.T, dir string) *Scheduler {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); wg.Wait() })
	reg := sqlitex.NewRegistry()
	t.Cleanup(func() { reg.Close() })
	return New(Deps{
		Ctx: ctx, Wg: &wg, Log: zap.NewNop,
		Conn: func() (*ormu.Queries, *sqlitex.TrackedDB, *errs.Error) {
			return ormu.ConnAt(context.Background(), reg, filepath.Join(dir, "banpub.db"))
		},
		DataDir: func() string { return dir }, StrategyDir: func() string { return dir },
		BacktestDir: func() string { return filepath.Join(dir, "backtest") },
		Progress:    func(int64, float64) {},
		Collect:     func(string, string) (*ormu.Task, error) { return nil, nil },
		Annotate: func(row *ormu.Task, info string) string {
			if info == "" {
				return row.Info
			}
			return info
		},
		Stamp: func(info string, _ time.Duration) string { return info },
	})
}

func addTask(t *testing.T, s *Scheduler, params ormu.AddTaskParams) *ormu.Task {
	t.Helper()
	qu, conn, err := s.deps.Conn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	task, addErr := qu.AddTask(context.Background(), params)
	if addErr != nil {
		t.Fatal(addErr)
	}
	return task
}

func getTask(t *testing.T, s *Scheduler, id int64) *ormu.Task {
	t.Helper()
	qu, conn, err := s.deps.Conn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	task, getErr := qu.GetTask(context.Background(), id)
	if getErr != nil {
		t.Fatal(getErr)
	}
	return task
}

func TestCancelQueuedBacktestNeverStarts(t *testing.T) {
	s := testScheduler(t, t.TempDir())
	task := addTask(t, s, ormu.AddTaskParams{Mode: "backtest", Path: "queued", Status: ormu.BtStatusInit,
		Info: `{"batchId":"batch-a"}`})
	for range 2 {
		if _, err := s.Cancel(context.Background(), task.ID, tasks.ModeBacktest); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	if err := s.Run(cmd, task); !errors.Is(err, ErrNotQueued) || cmd.Process != nil {
		t.Fatalf("cancelled queue item started: %v", err)
	}
	row := getTask(t, s, task.ID)
	if row.Status != tasks.StatusCancelled || row.Info != `{"batchId":"batch-a"}` {
		t.Fatalf("expected cancelled task with batch metadata: %+v", row)
	}
}

func TestCancelFaults(t *testing.T) {
	s := testScheduler(t, t.TempDir())
	done := addTask(t, s, ormu.AddTaskParams{Mode: "backtest", Status: ormu.BtStatusDone})
	script := addTask(t, s, ormu.AddTaskParams{Mode: tasks.ModeScript, Status: ormu.BtStatusInit})
	running := addTask(t, s, ormu.AddTaskParams{Mode: "backtest", Status: ormu.BtStatusRunning})
	for _, test := range []struct {
		id   int64
		mode string
		want error
	}{
		{done.ID, "", ErrConflict}, {running.ID, "", ErrConflict}, {script.ID, "", ErrNotFound},
		{done.ID, tasks.ModeOptimize, ErrNotFound}, {done.ID + 100, "", ErrNotFound},
	} {
		if _, err := s.Cancel(context.Background(), test.id, test.mode); !errors.Is(err, test.want) {
			t.Fatalf("cancel %d/%q = %v, want %v", test.id, test.mode, err, test.want)
		}
	}
}

func TestCancelRunningOptimizeTerminatesProcessTree(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the test uses a POSIX subprocess")
	}
	dir := t.TempDir()
	s := testScheduler(t, dir)
	task := addTask(t, s, ormu.AddTaskParams{Mode: tasks.ModeOptimize, Path: "run-a", Status: ormu.BtStatusRunning})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "sh", "-c", "sleep 60 & wait")
	ConfigureProcessTree(cmd)
	if err := s.startOptimizeCommand(task.ID, cmd); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Cancel(context.Background(), task.ID, tasks.ModeOptimize); err != nil {
		t.Fatal(err)
	}
	err := cmd.Wait()
	if err == nil || ctx.Err() != nil {
		t.Fatalf("cancellation did not terminate the process promptly: %v, context=%v", err, ctx.Err())
	}
	s.finishOptimize(task.ID, err)
	if row := getTask(t, s, task.ID); row.Status != tasks.StatusCancelled {
		t.Fatalf("finish replaced the cancelled state: %+v", row)
	}
	if s.Running() != 0 {
		t.Fatalf("slot leaked: %d", s.Running())
	}
}

func TestOptimizeCommandPreservesPathsWithSpaces(t *testing.T) {
	s := testScheduler(t, t.TempDir())
	dir := filepath.Join(t.TempDir(), "with spaces")
	cmd, err := s.optimizeCommand("banbot", dir, OptimizeLaunch{Args: []string{"optimize"}})
	if err != nil {
		t.Fatal(err)
	}
	spec := filepath.Join(dir, WorkbenchSpecFile)
	n := len(cmd.Args)
	if cmd.Args[3] != filepath.Join(dir, "config.yml") || cmd.Args[n-2] != "--workbench-spec" || cmd.Args[n-1] != "@"+spec {
		t.Fatalf("unexpected arguments: %q", cmd.Args)
	}
	if _, err := os.Stat(spec); err != nil {
		t.Fatalf("workbench spec file missing: %v", err)
	}
	for _, item := range cmd.Env {
		if strings.HasPrefix(item, "BANBOT_OPT_") || strings.HasPrefix(item, "BANBOT_LIFECYCLE") || strings.HasPrefix(item, "BANBOT_BT_") {
			t.Fatalf("control-plane setting leaked into the environment: %s", item)
		}
	}
	if _, err := s.optimizeCommand("banbot", dir, OptimizeLaunch{Args: []string{"tool"}}); err == nil {
		t.Fatal("accepted a command that is not an optimization")
	}
}

// "backup" of a config whose task is still queued or running must leave that row on the directory
// its process writes to.
func TestBackupLeavesUnfinishedTaskInPlace(t *testing.T) {
	dir := t.TempDir()
	s := testScheduler(t, dir)
	root := filepath.Join(dir, "backtest")
	base := filepath.Join(root, "h1")
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	task := addTask(t, s, ormu.AddTaskParams{Mode: tasks.ModeBacktest, Path: "h1", Status: ormu.BtStatusRunning})
	qu, conn, err := s.deps.Conn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	abs, owned, backupErr := backupReport(context.Background(), qu, root, base, "h1")
	if backupErr != nil || abs != "" || owned {
		t.Fatalf("abs=%q owned=%v err=%v", abs, owned, backupErr)
	}
	if row := getTask(t, s, task.ID); row.Path != "h1" {
		t.Fatalf("running task repointed to %q", row.Path)
	}
}
