package sched

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

type fakeExecutor struct {
	run func(ctx context.Context, task *ormu.Task, progress func(float64)) error
}

func (f fakeExecutor) Run(ctx context.Context, task *ormu.Task, progress func(float64)) error {
	return f.run(ctx, task, progress)
}

func runExecute(t *testing.T, s *Scheduler, task *ormu.Task) {
	t.Helper()
	s.mu.Lock()
	s.running[task.ID] = nil
	s.mu.Unlock()
	s.deps.Wg.Add(1)
	s.execute(task)
}

func TestInProcessExecutorRunsAndFinishesTask(t *testing.T) {
	s := testScheduler(t, t.TempDir())
	var rates []float64
	s.deps.Progress = func(_ int64, v float64) { rates = append(rates, v) }
	s.deps.Collect = func(string, string) (*ormu.Task, error) { return &ormu.Task{Status: ormu.BtStatusDone}, nil }
	s.deps.Executor = fakeExecutor{run: func(_ context.Context, task *ormu.Task, progress func(float64)) error {
		if task.Args != "--out $backtest/a" {
			t.Errorf("args = %q", task.Args)
		}
		progress(0.5)
		return nil
	}}
	task := addTask(t, s, ormu.AddTaskParams{Mode: "backtest", Path: "a", Args: "--out $backtest/a", Status: ormu.BtStatusInit})
	runExecute(t, s, task)
	if row := getTask(t, s, task.ID); row.Status != ormu.BtStatusDone || row.Progress != 1 {
		t.Fatalf("task not done: %+v", row)
	}
	if len(rates) != 2 || rates[0] != 0.5 || rates[1] != 1 {
		t.Fatalf("progress = %v", rates)
	}
}

func TestInProcessExecutorFailureFailsTask(t *testing.T) {
	s := testScheduler(t, t.TempDir())
	s.deps.Executor = fakeExecutor{run: func(context.Context, *ormu.Task, func(float64)) error { return errors.New("boom") }}
	task := addTask(t, s, ormu.AddTaskParams{Mode: "backtest", Path: "a", Status: ormu.BtStatusInit})
	runExecute(t, s, task)
	if row := getTask(t, s, task.ID); row.Status != ormu.BtStatusFail || row.Info != "boom" {
		t.Fatalf("task not failed: %+v", row)
	}
}

func TestInProcessExecutorPanicFailsTask(t *testing.T) {
	s := testScheduler(t, t.TempDir())
	s.deps.Executor = fakeExecutor{run: func(context.Context, *ormu.Task, func(float64)) error { panic("kaput") }}
	task := addTask(t, s, ormu.AddTaskParams{Mode: "backtest", Path: "a", Status: ormu.BtStatusInit})
	runExecute(t, s, task)
	if row := getTask(t, s, task.ID); row.Status != ormu.BtStatusFail {
		t.Fatalf("panic must fail the task: %+v", row)
	}
}

func TestInProcessExecutorCancelStopsRun(t *testing.T) {
	s := testScheduler(t, t.TempDir())
	started := make(chan struct{})
	s.deps.Executor = fakeExecutor{run: func(ctx context.Context, _ *ormu.Task, _ func(float64)) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}}
	task := addTask(t, s, ormu.AddTaskParams{Mode: "backtest", Path: "a", Status: ormu.BtStatusInit})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); runExecute(t, s, task) }()
	<-started
	if _, err := s.Cancel(context.Background(), task.ID, tasks.ModeBacktest); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if row := getTask(t, s, task.ID); row.Status != tasks.StatusCancelled {
		t.Fatalf("cancelled run must keep its state: %+v", row)
	}
}

func TestInProcessExecutorRefusalIsRequeued(t *testing.T) {
	s := testScheduler(t, t.TempDir())
	s.deps.Executor = fakeExecutor{run: func(context.Context, *ormu.Task, func(float64)) error { return ErrNotInProcess }}
	task := addTask(t, s, ormu.AddTaskParams{Mode: "backtest", Path: "a", Status: ormu.BtStatusInit})
	s.mu.Lock()
	s.running[task.ID] = nil
	s.mu.Unlock()
	handled, err := s.runInProcess(task)
	if handled || err != nil {
		t.Fatalf("refusal must hand over to the process backend: %v %v", handled, err)
	}
	if row := getTask(t, s, task.ID); row.Status != ormu.BtStatusInit {
		t.Fatalf("refused task must be queued again: %+v", row)
	}
}

func TestWorkerArgsRunTheTaskOfflineCapable(t *testing.T) {
	got := workerArgs("--out $backtest/a --config $backtest/a/config.yml")
	want := []string{"backtest", "--offline-fallback", "--out", "$backtest/a", "--config", "$backtest/a/config.yml"}
	if !slices.Equal(got, want) {
		t.Fatalf("worker args = %v", got)
	}
}
