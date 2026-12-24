package report

import (
	"testing"

	"github.com/banbox/banbot/orm/ormu"
)

func TestProgressOfReportsOnlyWhatIsKnown(t *testing.T) {
	task := &ormu.Task{Mode: "backtest", Status: ormu.BtStatusRunning, Progress: (19 + 5.0) / 29,
		Config:  "run_policy:\n  - name: ma:demo\n    run_timeframes: [1h]\ntime_start: '20240101'\ntime_end: '20240111'\n",
		StartAt: 1704067200000, StopAt: 1704931200000}
	got := ProgressOf(task, 1_000, 61_000)
	if got == nil || *got.ElapsedMS != 60_000 || got.Phase != "replaying" || *got.ReplayPct != 50 ||
		got.SimulatedDate != "2024-01-06" || got.Basis == "" {
		t.Fatalf("progress = %+v", got)
	}
	task.Progress = 0.1
	if got = ProgressOf(task, 0, 61_000); got.Phase != "preparing" || got.ElapsedMS != nil || got.SimulatedDate != "" {
		t.Fatalf("preparing without a start time = %+v", got)
	}
	done := &ormu.Task{Mode: "backtest", Status: ormu.BtStatusDone, Info: `{"runDurationMS":1234}`}
	if got = ProgressOf(done, 0, 61_000); *got.ElapsedMS != 1234 || got.Phase != "" {
		t.Fatalf("done = %+v", got)
	}
	if ProgressOf(&ormu.Task{Mode: "backtest", Status: ormu.BtStatusInit}, 0, 1) != nil {
		t.Fatal("a queued task has no run progress")
	}
}
