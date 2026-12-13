package scriptrun

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

func TestReadPagePagesRowsAndKeepsExtrasOnFirstPage(t *testing.T) {
	dir := t.TempDir()
	rows := make([]any, 5)
	for i := range rows {
		rows[i] = map[string]any{"i": i}
	}
	raw, _ := json.Marshal(map[string]any{"output": map[string]any{"rows": rows, "columns": []string{"i"}}})
	if err := WriteResult(dir, 7, raw); err != nil {
		t.Fatal(err)
	}
	task := &ormu.Task{ID: 7, Status: ormu.BtStatusDone}
	first, err := ReadPage(dir, task, 0, 2)
	if err != nil || len(first.Rows) != 2 || first.NextOffset != 2 || first.TotalRows != 5 || first.Extra["columns"] == nil {
		t.Fatalf("first = %+v, %v", first, err)
	}
	last, err := ReadPage(dir, task, 4, 2)
	if err != nil || len(last.Rows) != 1 || last.NextOffset != 0 || last.Extra != nil {
		t.Fatalf("last = %+v, %v", last, err)
	}
	if _, err := ReadPage(dir, task, -1, 2); !errors.Is(err, sched.ErrInvalid) {
		t.Fatalf("negative cursor = %v", err)
	}
	RemoveResult(dir, 7)
	if _, err := ReadPage(dir, task, 0, 2); !errors.Is(err, sched.ErrNotFound) {
		t.Fatalf("removed result = %v", err)
	}
	running, err := ReadPage(dir, &ormu.Task{ID: 8, Status: ormu.BtStatusRunning}, 0, 2)
	if err != nil || running.State != "running" || running.Rows != nil {
		t.Fatalf("running = %+v, %v", running, err)
	}
}

func TestStateNamesLifecycle(t *testing.T) {
	for status, want := range map[int64]string{ormu.BtStatusInit: "queued", ormu.BtStatusDone: "done",
		tasks.StatusCancelled: "cancelled", tasks.StatusInterrupted: "interrupted", ormu.BtStatusFail: "failed"} {
		if got := State(status); got != want {
			t.Fatalf("State(%d) = %q, want %s", status, got, fmt.Sprint(want))
		}
	}
}
