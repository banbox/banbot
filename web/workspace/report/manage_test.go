package report

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"go.uber.org/zap"
)

// A running task keeps writing its report, so deleting it must be refused.
func TestDeleteRefusesRunningTask(t *testing.T) {
	dir := t.TempDir()
	reg := sqlitex.NewRegistry()
	t.Cleanup(func() { reg.Close() })
	qu, conn, err := ormu.ConnAt(context.Background(), reg, filepath.Join(dir, "banpub.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	layout := Layout{BacktestDir: filepath.Join(dir, "backtest"), DataDir: dir}
	out := filepath.Join(dir, "backtest", "h1")
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Fatal(err)
	}
	task, addErr := qu.AddTask(context.Background(), ormu.AddTaskParams{Mode: "backtest", Path: "h1", Status: ormu.BtStatusRunning})
	if addErr != nil {
		t.Fatal(addErr)
	}
	for _, call := range []struct {
		ids    []int64
		hashes []string
	}{{ids: []int64{task.ID}}, {hashes: []string{"h1"}}} {
		res, delErr := Delete(context.Background(), qu, layout, call.ids, call.hashes, zap.NewNop())
		if delErr != nil || res.Fail != 1 || res.Success != 0 {
			t.Fatalf("res=%+v err=%v", res, delErr)
		}
		if _, statErr := os.Stat(out); statErr != nil {
			t.Fatal(statErr)
		}
		if _, getErr := qu.GetTask(context.Background(), task.ID); getErr != nil {
			t.Fatal(getErr)
		}
	}
}
