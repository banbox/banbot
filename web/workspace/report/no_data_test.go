package report

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
)

func TestNoDataFactOnTaskViewsAndCompare(t *testing.T) {
	task := &ormu.Task{ID: 1, Mode: "backtest", Status: ormu.BtStatusDone, Info: `{"barNum":0}`, Pairs: "ETH/USDT",
		Periods: "8h", StartAt: 1_000 * 86_400_000, StopAt: 1_010 * 86_400_000}
	view := task.ToMap()
	AppendMetadata(task, view)
	if view["no_data"] != true {
		t.Fatalf("view = %v", view)
	}
	reason := NoDataOf(task)
	if reason.BarsProcessed != 0 || len(reason.Pairs) != 1 || reason.Timeframes[0] != "8h" || reason.Next == "" {
		t.Fatalf("reason = %+v", reason)
	}
	if facts := RunFactsOf(task); facts.OrderNum != 0 || *facts.BarsProcessed != 0 || *facts.PeriodDays != 10 {
		t.Fatalf("facts = %+v", facts)
	}
	full := &ormu.Task{Mode: "backtest", Status: ormu.BtStatusDone, Info: `{"barNum":5}`}
	for _, other := range []*ormu.Task{full, {Mode: "backtest", Status: ormu.BtStatusDone, Info: "{}"},
		{Mode: "backtest", Status: ormu.BtStatusFail, Info: `{"barNum":0}`}} {
		if NoDataOf(other) != nil {
			t.Fatalf("unexpected no_data: %+v", other)
		}
	}
	svc := NewService(Deps{Layout: func() Layout { return Layout{BacktestDir: t.TempDir(), DataDir: t.TempDir()} }})
	row := svc.CompareRow(task)
	if !row.NoData || row.Metrics["sharpe"] != nil || noDataWarning([]CompareRow{row})[0].Code != "NO_DATA" {
		t.Fatalf("row = %+v", row)
	}
}

// Sorted lists rank only runs with a result.
func TestSortedTasksPutRunsWithoutDataLast(t *testing.T) {
	ctx := context.Background()
	reg := sqlitex.NewRegistry()
	t.Cleanup(func() { _ = reg.Close() })
	qu, conn, openErr := ormu.ConnAt(ctx, reg, filepath.Join(t.TempDir(), "banpub.db"))
	if openErr != nil {
		t.Fatal(openErr)
	}
	defer conn.Close()
	var ids []int64
	for _, p := range []ormu.AddTaskParams{
		{Mode: "backtest", Status: ormu.BtStatusDone, Sharpe: -1, ProfitRate: -5, Info: `{"barNum":9,"steadyScore":-1}`},
		{Mode: "backtest", Status: ormu.BtStatusDone, Sharpe: 0, ProfitRate: 0, Info: `{"barNum":0,"steadyScore":0}`},
	} {
		id, err := qu.AddTask(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id.ID)
	}
	for _, key := range []string{ormu.TaskSortSharpe, ormu.TaskSortProfit, ormu.TaskSortSteady} {
		rows, err := qu.FindTasks(ctx, ormu.FindTasksParams{Sort: key})
		if err != nil || len(rows) != 2 || rows[0].ID != ids[0] {
			t.Fatalf("sort %s: %v %v", key, rows, err)
		}
	}
}
