package backtest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/gofiber/fiber/v2"
)

func TestBacktestOrderLifecycleRoute(t *testing.T) {
	server := newTestDevServer(t.TempDir())
	t.Cleanup(func() { server.Stop() })
	queries, conn, connErr := server.Conn()
	if connErr != nil {
		t.Fatal(connErr)
	}
	task, err := queries.AddTask(t.Context(), ormu.AddTaskParams{
		Mode: "backtest", Path: "run", Status: ormu.BtStatusDone,
		Info: `{"separate":true,"reportPaths":["run/policy_1","run/policy_2"]}`,
	})
	conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(server.BacktestDir(), "run", "policy_2")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "detail.json"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	data := `{"order_id":"7","kind":"entry_created","time_ms":1}` + "\n" +
		`{"order_id":"9007199254740993","kind":"exit_filled","time_ms":null}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, opt.BacktestLifecycleFile), []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	app := fiber.New()
	regAPI(server, app.Group("/api/dev"))
	url := fmt.Sprintf("/api/dev/bt_order_lifecycle?task_id=%d&order_id=9007199254740993", task.ID)
	for _, tc := range []struct {
		query  string
		status int
	}{
		{"", http.StatusNotFound},
		{"&result=1", http.StatusOK},
		{"&result=2", http.StatusNotFound},
	} {
		rsp, err := app.Test(httptest.NewRequest(http.MethodGet, url+tc.query, nil), -1)
		if err != nil {
			t.Fatal(err)
		}
		defer rsp.Body.Close()
		if rsp.StatusCode != tc.status {
			t.Fatalf("query %q returned %d, want %d", tc.query, rsp.StatusCode, tc.status)
		}
		if rsp.StatusCode == http.StatusOK {
			var result struct {
				Events    []opt.BacktestLifecycleEvent
				Truncated bool
			}
			err := json.NewDecoder(rsp.Body).Decode(&result)
			if err != nil || result.Truncated || len(result.Events) != 1 ||
				result.Events[0].OrderID != 9007199254740993 || result.Events[0].TimeMS != nil {
				t.Fatalf("unexpected timeline %+v (%v)", result, err)
			}
		}
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(filepath.Join(dir, opt.BacktestLifecycleFile), old, old); err != nil {
		t.Fatal(err)
	}
	rsp, err := app.Test(httptest.NewRequest(http.MethodGet, url+"&result=1", nil), -1)
	if err != nil {
		t.Fatal(err)
	}
	defer rsp.Body.Close()
	if rsp.StatusCode != http.StatusNotFound {
		t.Fatalf("stale sidecar returned %d", rsp.StatusCode)
	}
}
