package sched

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

// startRecovered runs what a server does at startup and returns the IDs its executor was handed.
func startRecovered(t *testing.T, dir string) (*Scheduler, chan int64) {
	t.Helper()
	s := testScheduler(t, dir)
	s.deps.Collect = func(string, string) (*ormu.Task, error) { return &ormu.Task{Status: ormu.BtStatusDone}, nil }
	ran := make(chan int64, 10)
	s.deps.Executor = fakeExecutor{run: func(_ context.Context, task *ormu.Task, _ func(float64)) error {
		ran <- task.ID
		return nil
	}}
	if err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	s.Start()
	return s, ran
}

func waitStatus(t *testing.T, s *Scheduler, id, status int64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for getTask(t, s, id).Status != status {
		if time.Now().After(deadline) {
			t.Fatalf("task %d = %+v, want status %d", id, getTask(t, s, id), status)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRecoverRequeuesOrphanedQueuedBacktest(t *testing.T) {
	dir := t.TempDir()
	// A previous process stored the row and exited before running it.
	task := addTask(t, testScheduler(t, dir), ormu.AddTaskParams{Mode: tasks.ModeBacktest, Path: "a", Status: ormu.BtStatusInit})
	s, ran := startRecovered(t, dir)
	waitStatus(t, s, task.ID, ormu.BtStatusDone)
	if len(ran) != 1 || <-ran != task.ID {
		t.Fatal("orphaned task must run exactly once")
	}
}

func TestRecoverLeavesQueueOfLiveProcess(t *testing.T) {
	dir := t.TempDir()
	// The owner is alive with the row in its queue, waiting for a slot.
	owner := testScheduler(t, dir)
	task := addTask(t, owner, ormu.AddTaskParams{Mode: tasks.ModeBacktest, Path: "a", Status: ormu.BtStatusInit})
	if !owner.Enqueue(task) {
		t.Fatal("enqueue")
	}
	other, ran := startRecovered(t, dir)
	time.Sleep(200 * time.Millisecond)
	if len(ran) != 0 {
		t.Fatal("another process took a queued task from its live owner")
	}
	if got := getTask(t, other, task.ID); got.Status != ormu.BtStatusInit {
		t.Fatalf("row = %+v", got)
	}
	// The queue lease is a file lock held by the owner: without this the collector may finalize the owner's
	// lock file during the wait, which releases the lock as if its process had exited.
	runtime.KeepAlive(owner)
}
