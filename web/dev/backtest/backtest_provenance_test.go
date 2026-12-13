package backtest

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
)

func TestBacktestResultSource(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	task := btExtAddTask(t, s, ormu.AddTaskParams{Path: "report", Status: ormu.BtStatusDone})
	dir := filepath.Join(s.BacktestDir(), task.Path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	write := func(name, contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	assertSource := func(want string) {
		t.Helper()
		var response map[string]any
		path := fmt.Sprintf("bt_detail?task_id=%d", task.ID)
		btExtRequest(t, s, http.MethodGet, path+"&research=true", nil, http.StatusOK, &response)
		if response["result_source"] != want {
			t.Fatalf("result source = %q, want %q", response["result_source"], want)
		}
	}

	write("config.yml", btExtTestConfig)
	assertSource("")
	write("detail.json", "{}")
	assertSource("detail.json")
	write("run.json", `{"version":1,"status":"complete"}`)
	assertSource("run.json")
}
