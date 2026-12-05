package dev

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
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
	download, imported, backtest, optimize := running(mcpDownloadMode), running(dataImportMode), running("backtest"), running(optimizeMode)
	build := running(buildTaskMode)
	queued := addCenterTask(t, original, ormu.AddTaskParams{Mode: "backtest", Status: ormu.BtStatusInit})
	finished := addCenterTask(t, original, ormu.AddTaskParams{Mode: optimizeMode, Status: ormu.BtStatusDone})

	restarted := newTestDevServer(dir)
	defer func() { restarted.Stop(); restarted.Join() }()
	for range 2 {
		if err := restarted.RecoverTaskExecutions(); err != nil {
			t.Fatal(err)
		}
	}

	var list struct {
		Data struct{ Tasks []taskCenterRow }
	}
	btExtRequest(t, restarted, "GET", "tasks?status=6", nil, 200, &list)
	if len(list.Data.Tasks) != 4 {
		t.Fatalf("interrupted tasks: %+v", list.Data.Tasks)
	}
	registry := restarted.MCPRegistry()
	for _, original := range []*ormu.Task{download, imported, backtest, optimize} {
		var body struct{ Data taskCenterDetail }
		btExtRequest(t, restarted, "GET", fmt.Sprintf("task?id=%d", original.ID), nil, 200, &body)
		if body.Data.Status != btStatusInterrupted || body.Data.Progress != original.Progress || body.Data.CanCancel {
			t.Fatalf("HTTP task = %+v", body.Data)
		}
		result := callMCP(t, registry, mcp.Read, "get_task_center_status", mcpTaskArgs{TaskID: original.ID})
		center, ok := result.Data.(mcpCenterTask)
		if result.Error != nil || !ok || center.Stage != "interrupted" || center.Status != body.Data.Status || center.Progress != original.Progress {
			t.Fatalf("MCP task center result = %+v", result)
		}
		if original.Mode == dataImportMode {
			continue // The generic status tool exposes only MCP submission modes.
		}
		result = callMCP(t, registry, mcp.Read, "get_task", mcpTaskStatusArgs{TaskID: original.ID, WaitMS: 100})
		status, ok := result.Data.(map[string]any)
		if result.Error != nil || !ok || status["stage"] != "interrupted" || status["terminal"] != true || status["updated_at_ms"] == nil ||
			status["retry_suggestion"] == nil {
			t.Fatalf("MCP task status result = %+v", result)
		}
	}
	var downloadView struct{ Data taskCenterDetail }
	btExtRequest(t, restarted, "GET", fmt.Sprintf("download_task?id=%d", download.ID), nil, 200, &downloadView)
	if downloadView.Data.Status != btStatusInterrupted {
		t.Fatalf("download detail = %+v", downloadView)
	}
	for _, want := range []*ormu.Task{build, queued, finished} {
		got, err := restarted.lookupCenterTask(t.Context(), want.ID)
		if err != nil || got.Status != want.Status {
			t.Fatalf("task %d = %+v, %v", want.ID, got, err)
		}
	}
	var rerun struct{ Data struct{ ID int64 } }
	btExtRequest(t, restarted, "POST", "rerun_backtest", btTaskID{TaskID: backtest.ID}, 200, &rerun)
	replacement, err := restarted.lookupCenterTask(t.Context(), rerun.Data.ID)
	if err != nil || replacement.ID == backtest.ID || replacement.Status != ormu.BtStatusInit {
		t.Fatalf("replacement = %+v, %v", replacement, err)
	}
	if got, err := restarted.lookupCenterTask(t.Context(), backtest.ID); err != nil || got.Status != btStatusInterrupted {
		t.Fatalf("original task = %+v, %v", got, err)
	}
}

func TestTaskRecoveryRerunRejectsCrossOrigin(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	app := newWebApp()
	s.regBtExtAPI(app.Group("/api/dev"))
	req := httptest.NewRequest(http.MethodPost, "/api/dev/rerun_backtest", strings.NewReader(`{"task_id":1}`))
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "http://localhost:9999")
	res, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin rerun returned %d", res.StatusCode)
	}
}

func TestTaskRecoveryKeepsLiveMaintenanceOwner(t *testing.T) {
	dir := t.TempDir()
	owner := newTestDevServer(dir)
	defer owner.Stop()
	_, conn, openErr := owner.Conn()
	if openErr != nil {
		t.Fatal(openErr)
	}
	defer conn.Close()
	tx, err := conn.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	params := ormu.AddTaskParams{Mode: mcpDownloadMode, Status: ormu.BtStatusRunning}
	task, lease, err := owner.insertMaintenanceTask(t.Context(), tx, params, func(int64) error { return tx.Commit() })
	if err != nil {
		t.Fatal(err)
	}
	restarted := newTestDevServer(dir)
	defer restarted.Stop()
	active, err := restarted.recoverTaskExecutions(t.Context(), nil)
	if err != nil || len(active) != 1 || active[0] != task.ID {
		lease.close()
		t.Fatalf("expected live task %d, got %v, %v", task.ID, active, err)
	}
	if got, err := restarted.lookupCenterTask(t.Context(), task.ID); err != nil || got.Status != ormu.BtStatusRunning {
		lease.close()
		t.Fatalf("live task = %+v, %v", got, err)
	}
	lease.close()
	next, err := restarted.recoverTaskExecutions(t.Context(), active)
	if err != nil || len(next) != 0 {
		t.Fatalf("recheck after executor exit = %v, %v", next, err)
	}
	if got, err := restarted.lookupCenterTask(t.Context(), task.ID); err != nil || got.Status != btStatusInterrupted {
		t.Fatalf("orphaned task = %+v, %v", got, err)
	}
}

func TestTaskExecutionWorkerHelper(t *testing.T) {
	if os.Getenv("BANBOT_TEST_TASK_EXECUTION_WORKER") == "1" {
		time.Sleep(time.Minute)
	}
}

func TestTaskRecoveryPreservesInheritedWorkerLock(t *testing.T) {
	dir := t.TempDir()
	owner := newTestDevServer(dir)
	defer owner.Stop()
	task := addCenterTask(t, owner, ormu.AddTaskParams{Mode: "backtest", Status: ormu.BtStatusRunning})
	lease, err := owner.acquireTaskExecution(task.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.root.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestTaskExecutionWorkerHelper$")
	cmd.Env = append(os.Environ(), "BANBOT_TEST_TASK_EXECUTION_WORKER=1")
	lease.attach(cmd)
	if err := cmd.Start(); err != nil {
		lease.close()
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
	restarted := newTestDevServer(dir)
	defer restarted.Stop()
	if _, err := restarted.acquireTaskExecution(task.ID); !errors.Is(err, errTaskExecuting) {
		t.Fatalf("worker did not retain its lock: %v", err)
	}
	active, err := restarted.recoverTaskExecutions(t.Context(), nil)
	if err != nil || len(active) != 1 {
		t.Fatalf("discover active worker = %v, %v", active, err)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	if _, err := restarted.recoverTaskExecutions(t.Context(), active); err != nil {
		t.Fatal(err)
	}
	if _, err := lease.root.Stat(lease.name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recovered lock file remains: %v", err)
	}
	if got, err := restarted.lookupCenterTask(t.Context(), task.ID); err != nil || got.Status != btStatusInterrupted {
		t.Fatalf("orphaned task = %+v, %v", got, err)
	}
}
