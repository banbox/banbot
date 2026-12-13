package tasks

import (
	"fmt"
	"github.com/banbox/banbot/web/workspace/devapi"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	wtask "github.com/banbox/banbot/web/workspace/task"

	dbt "github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

func TestTaskRecoveryPublishesInterruptedStatus(t *testing.T) {
	dir := t.TempDir()
	original := newTestDevServer(dir)
	defer original.Stop()
	running := func(mode string) *ormu.Task {
		return addCenterTask(t, original, ormu.AddTaskParams{
			Mode: mode, Status: ormu.BtStatusRunning, Progress: 0.4, CreateAt: 123, Config: btExtTestConfig,
		})
	}
	download, imported, backtest, optimize := running(common.McpDownloadMode), running(common.DataImportMode), running("backtest"), running(common.OptimizeMode)
	build := running(common.BuildTaskMode)
	queued := addCenterTask(t, original, ormu.AddTaskParams{Mode: "backtest", Status: ormu.BtStatusInit})
	finished := addCenterTask(t, original, ormu.AddTaskParams{Mode: common.OptimizeMode, Status: ormu.BtStatusDone})

	restarted := newTestDevServer(dir)
	defer func() { restarted.Stop(); restarted.Join() }()
	for range 2 {
		if err := restarted.RecoverTaskExecutions(); err != nil {
			t.Fatal(err)
		}
	}

	var list op.Page[taskCenterRow]
	btExtRequest(t, restarted, "GET", "tasks?status=6", nil, 200, &list)
	if len(list.Items) != 4 {
		t.Fatalf("interrupted tasks: %+v", list.Items)
	}
	registry := mcpRegistry(restarted)
	for _, original := range []*ormu.Task{download, imported, backtest, optimize} {
		var body taskCenterDetail
		btExtRequest(t, restarted, "GET", fmt.Sprintf("task?id=%d", original.ID), nil, 200, &body)
		if body.Status != wtask.StatusInterrupted || body.Progress != original.Progress || body.CanCancel {
			t.Fatalf("HTTP task = %+v", body)
		}
		result := callMCP(t, registry, mcp.Read, "get_task_center_status", devapi.McpTaskArgs{TaskID: original.ID})
		center, ok := resultData[taskStatusOut](t, result)
		if result.Error != nil || !ok || center.Stage != "interrupted" || center.Status != body.Status || center.Progress != original.Progress {
			t.Fatalf("MCP task center result = %+v", result)
		}
		if original.Mode == common.DataImportMode {
			continue // The generic status tool exposes only MCP submission modes.
		}
		result = callMCP(t, registry, mcp.Read, "get_task", dbt.McpTaskStatusArgs{TaskID: original.ID, WaitMS: 100})
		status, ok := result.Data.(map[string]any)
		if result.Error != nil || !ok || status["stage"] != "interrupted" || status["terminal"] != true || status["updated_at_ms"] == nil ||
			status["retry_suggestion"] == nil {
			t.Fatalf("MCP task status result = %+v", result)
		}
	}
	var downloadView downloadTaskOut
	btExtRequest(t, restarted, "GET", fmt.Sprintf("download_task?id=%d", download.ID), nil, 200, &downloadView)
	if downloadView.Status != wtask.StatusInterrupted {
		t.Fatalf("download detail = %+v", downloadView)
	}
	for _, want := range []*ormu.Task{build, queued, finished} {
		got, err := restarted.LookupCenterTask(t.Context(), want.ID)
		if err != nil || got.Status != want.Status {
			t.Fatalf("task %d = %+v, %v", want.ID, got, err)
		}
	}
	var rerun runBtOut
	btExtRequest(t, restarted, "POST", "rerun_backtest", dbt.BtTaskID{TaskID: backtest.ID}, 200, &rerun)
	replacement, err := restarted.LookupCenterTask(t.Context(), rerun.ID)
	if err != nil || replacement.ID == backtest.ID || replacement.Status != ormu.BtStatusInit {
		t.Fatalf("replacement = %+v, %v", replacement, err)
	}
	if got, err := restarted.LookupCenterTask(t.Context(), backtest.ID); err != nil || got.Status != wtask.StatusInterrupted {
		t.Fatalf("original task = %+v, %v", got, err)
	}
}

func TestTaskRecoveryRerunRejectsCrossOrigin(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	app := newWebApp()
	regAPI(s, app.Group("/api/dev"))
	req := httptest.NewRequest(http.MethodPost, "/api/dev/rerun_backtest", strings.NewReader(`{"task_id":1}`))
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "http://localhost:9999")
	res, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin rerun returned %d", res.StatusCode)
	}
}
