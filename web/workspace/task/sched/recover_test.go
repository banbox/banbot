package sched

import (
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

func TestRecoveryKeepsLiveMaintenanceOwner(t *testing.T) {
	dir := t.TempDir()
	owner := testScheduler(t, dir)
	_, conn, openErr := owner.deps.Conn()
	if openErr != nil {
		t.Fatal(openErr)
	}
	defer conn.Close()
	tx, err := conn.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	params := ormu.AddTaskParams{Mode: tasks.ModeDownload, Status: ormu.BtStatusRunning}
	task, lease, err := owner.InsertMaintenanceTask(t.Context(), tx, params, func(int64) error { return tx.Commit() })
	if err != nil {
		t.Fatal(err)
	}
	restarted := testScheduler(t, dir)
	active, err := restarted.recoverRows(t.Context(), nil)
	if err != nil || len(active) != 1 || active[0] != task.ID {
		lease.Close()
		t.Fatalf("expected live task %d, got %v, %v", task.ID, active, err)
	}
	if got := getTask(t, restarted, task.ID); got.Status != ormu.BtStatusRunning {
		lease.Close()
		t.Fatalf("live task = %+v", got)
	}
	lease.Close()
	next, err := restarted.recoverRows(t.Context(), active)
	if err != nil || len(next) != 0 {
		t.Fatalf("recheck after executor exit = %v, %v", next, err)
	}
	if got := getTask(t, restarted, task.ID); got.Status != tasks.StatusInterrupted {
		t.Fatalf("orphaned task = %+v", got)
	}
}

func TestExecutionWorkerHelper(t *testing.T) {
	if os.Getenv("BANBOT_TEST_TASK_EXECUTION_WORKER") == "1" {
		time.Sleep(time.Minute)
	}
}

func TestRecoveryPreservesInheritedWorkerLock(t *testing.T) {
	dir := t.TempDir()
	owner := testScheduler(t, dir)
	task := addTask(t, owner, ormu.AddTaskParams{Mode: tasks.ModeBacktest, Status: ormu.BtStatusRunning})
	lease, err := owner.Acquire(task.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.root.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestExecutionWorkerHelper$")
	cmd.Env = append(os.Environ(), "BANBOT_TEST_TASK_EXECUTION_WORKER=1")
	lease.Attach(cmd)
	if err := cmd.Start(); err != nil {
		lease.Close()
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	// Simulate supervisor death, which closes the descriptor without unlinking.
	if err := lease.file.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := testScheduler(t, dir)
	if _, err := restarted.Acquire(task.ID); !errors.Is(err, ErrExecuting) {
		t.Fatalf("worker did not retain its lock: %v", err)
	}
	active, err := restarted.recoverRows(t.Context(), nil)
	if err != nil || len(active) != 1 {
		t.Fatalf("discover active worker = %v, %v", active, err)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	if _, err := restarted.recoverRows(t.Context(), active); err != nil {
		t.Fatal(err)
	}
	if _, err := lease.root.Stat(lease.name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recovered lock file remains: %v", err)
	}
	if got := getTask(t, restarted, task.ID); got.Status != tasks.StatusInterrupted {
		t.Fatalf("orphaned task = %+v", got)
	}
}

func TestRecoverMigratesLegacyArgs(t *testing.T) {
	s := testScheduler(t, t.TempDir())
	legacy := addTask(t, s, ormu.AddTaskParams{Mode: tasks.ModeBacktest, Path: "a", Status: ormu.BtStatusDone,
		Args: "-separate -out $backtest/a -prg uiPrg -no-default -config $backtest/a/config.yml"})
	for range 2 {
		if err := s.Recover(); err != nil {
			t.Fatal(err)
		}
	}
	want := "--separate --out $backtest/a --prg uiPrg --no-default --config $backtest/a/config.yml"
	if got := getTask(t, s, legacy.ID).Args; got != want {
		t.Fatalf("args = %q, want %q", got, want)
	}
}
