package dev

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	tasks "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/op"
)

func addCenterTask(t *testing.T, s *DevServer, params ormu.AddTaskParams) *ormu.Task {
	t.Helper()
	qu, conn, err := s.Conn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	task, addErr := qu.AddTask(t.Context(), params)
	if addErr != nil {
		t.Fatal(addErr)
	}
	return task
}

func TestTaskCenterFiltersPaginationAndWorkspace(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	first := addCenterTask(t, s, ormu.AddTaskParams{Mode: "backtest", Status: ormu.BtStatusInit, Config: "password: never-emit"})
	addCenterTask(t, s, ormu.AddTaskParams{Mode: optimizeMode, Status: ormu.BtStatusDone})
	last := addCenterTask(t, s, ormu.AddTaskParams{Mode: "backtest", Status: ormu.BtStatusInit})
	internal := addCenterTask(t, s, ormu.AddTaskParams{Mode: "inner", Status: ormu.BtStatusInit})

	var body op.Page[taskCenterRow]
	params := "tasks?mode=backtest&status=1&limit=1"
	btExtRequest(t, s, "GET", params, nil, 200, &body)
	if len(body.Items) != 1 || body.Items[0].ID != last.ID || body.NextCursor != op.IntCursor(last.ID) {
		t.Fatalf("first page: %+v", body)
	}
	body = op.Page[taskCenterRow]{}
	btExtRequest(t, s, "GET", fmt.Sprintf("%s&cursor=%s", params, op.IntCursor(last.ID)), nil, 200, &body)
	if len(body.Items) != 1 || body.Items[0].ID != first.ID || body.NextCursor != "" {
		t.Fatalf("second page: %+v", body)
	}
	btExtRequest(t, s, "GET", "tasks?mode=inner", nil, 400, nil)
	btExtRequest(t, s, "GET", fmt.Sprintf("task?id=%d", internal.ID), nil, 404, nil)
	btExtRequest(t, s, "GET", "task?id=..%2Fworkspace", nil, 400, nil)
	url := fmt.Sprintf("task?id=%d", first.ID)
	var detail taskCenterDetail
	btExtRequest(t, s, "GET", url, nil, 200, &detail)
	if detail.ID != first.ID || !detail.CanCancel {
		t.Fatalf("direct task: %+v", detail)
	}
	btExtRequest(t, newTestDevServer(t.TempDir()), "GET", url, nil, 404, nil)
	btExtRequest(t, s, "POST", "cancel_task", map[string]int64{"task_id": first.ID}, 200, nil)
	btExtRequest(t, s, "GET", url, nil, 200, &detail)
	if detail.CanCancel || detail.Status != btStatusCancelled {
		t.Fatalf("cancelled task: %+v", detail)
	}
}

func TestTaskCenterRequiresConfiguredWebAuthentication(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	app := newWebApp()
	app.Use(webBasicAuth("workspace-auth"))
	s.RegAPI(app.Group("/api/dev"))
	for _, path := range []string{"tasks", "task?id=1", "task_artifact?id=1", "cancel_task", "bt_optimize_draft?task_id=1"} {
		method := "GET"
		if path == "cancel_task" {
			method = "POST"
		}
		resp, err := app.Test(httptest.NewRequest(method, "/api/dev/"+path, nil))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s returned %d without credentials", path, resp.StatusCode)
		}
	}
	req := httptest.NewRequest("GET", "/api/dev/tasks", nil)
	req.SetBasicAuth("banbot", "workspace-auth")
	resp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("authorized list: %d", resp.StatusCode)
	}
}

func TestDevCancellationRequiresJSONAndSameOrigin(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	app := newWebApp()
	s.regTaskCenterAPI(app.Group("/api/dev"))
	s.regBtOps(app.Group("/api/dev"))
	s.regBtOps(app.Group("/api/dev"))
	s.regOptimizeAPI(app.Group("/api/dev"))
	for _, tc := range []struct {
		path, field, mode string
	}{
		{"cancel_task", "task_id", "backtest"},
		{"cancel_backtest", "task_id", "backtest"},
		{"cancel_optimize", "id", optimizeMode},
	} {
		t.Run(tc.path, func(t *testing.T) {
			task := addCenterTask(t, s, ormu.AddTaskParams{Mode: tc.mode, Status: ormu.BtStatusInit})
			for _, check := range []struct {
				origin, media, body string
				status              int
			}{
				{"http://localhost:9999", "application/json", fmt.Sprintf(`{"%s":%d}`, tc.field, task.ID), 403},
				{"http://localhost", "application/x-www-form-urlencoded", fmt.Sprintf("%s=%d", tc.field, task.ID), 415},
				{"http://localhost", "application/json", "{", 400},
				{"http://localhost", "application/json; charset=utf-8", fmt.Sprintf(`{"%s":%d}`, tc.field, task.ID), 200},
			} {
				req := httptest.NewRequest(http.MethodPost, "/api/dev/"+tc.path, strings.NewReader(check.body))
				req.Host = "localhost"
				req.Header.Set("Content-Type", check.media)
				req.Header.Set("Origin", check.origin)
				resp, err := app.Test(req)
				if err != nil {
					t.Fatal(err)
				}
				resp.Body.Close()
				if resp.StatusCode != check.status {
					t.Fatalf("status = %d, want %d", resp.StatusCode, check.status)
				}
				current, err := s.lookupCenterTask(t.Context(), task.ID)
				want := int64(ormu.BtStatusInit)
				if check.status == 200 {
					want = btStatusCancelled
				}
				if err != nil || current.Status != want {
					t.Fatalf("task after HTTP %d = %+v, want status %d, error %v", check.status, current, want, err)
				}
			}
		})
	}
}

func TestTaskCenterLogBoundariesAndRedaction(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	dir := filepath.Join(s.BacktestDir(), "run")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	secretLog := strings.Repeat("line\n", tasks.LogLimit) + "database=postgres://user:db-credential@host/demo\napi_key: \"hidden value\"\n"
	if err := os.WriteFile(filepath.Join(dir, "out.log"), []byte(secretLog), 0600); err != nil {
		t.Fatal(err)
	}
	task := &ormu.Task{Mode: "backtest", Path: "run", Status: ormu.BtStatusFail, Info: `{"batchId":"group","info":"authentication failed: token=private-value"}`}
	log, partial := s.researchTaskLog(task)
	if !partial || len(log) > tasks.LogLimit || strings.Contains(log, "db-credential") || strings.Contains(log, "hidden value") ||
		!strings.Contains(log, "api_key: [redacted]") {
		t.Fatalf("unexpected bounded log (%d bytes, partial=%t)", len(log), partial)
	}
	if got := tasks.Failure(task); got != "authentication failed: token=[redacted]" {
		t.Fatalf("failure: %q", got)
	}
	if err := os.Remove(filepath.Join(dir, "out.log")); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "private.log")
	if err := os.WriteFile(outside, []byte("outside workspace"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "out.log")); err != nil {
		t.Fatal(err)
	}
	if log, _ := s.researchTaskLog(task); log != "" {
		t.Fatal("log followed an external symlink")
	}
	task.Path = "../run"
	if log, _ := s.researchTaskLog(task); log != "" {
		t.Fatal("log followed a parent path")
	}
}

func TestBuildTaskRejectsInvalidCommandInputs(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	for _, args := range []editorBuildArgs{
		{OS: "linux;invalid", Arch: "arm64"},
		{OS: "linux", Arch: "arm64\nGOFLAGS=-x"},
		{OS: "linux", Path: "$/../outside"},
	} {
		_, err := s.buildStrategy(t.Context(), &args)
		if failure, ok := err.(*editorError); !ok || failure.status != 400 {
			t.Fatalf("unexpected result for %+v: %v", args, err)
		}
	}
	symlink := filepath.Join(s.DataDir(), "external")
	if err := os.Symlink(t.TempDir(), symlink); err != nil {
		t.Fatal(err)
	}
	if _, err := s.buildOutputPath("$/external/output", "linux"); err == nil {
		t.Fatal("build accepted a symlink outside the data directory")
	}
}

func TestBuildTaskArtifactExpiresAfterReplacement(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	path := filepath.Join(s.DataDir(), "bot_test")
	if err := os.WriteFile(path, []byte("binary"), 0600); err != nil {
		t.Fatal(err)
	}
	info := buildTaskInfo{taskCenterBuild: taskCenterBuild{OS: "linux", Arch: "arm64", Name: "bot_test"}, Target: "$/bot_test"}
	task, err := s.registerBuildTask(t.Context(), &info)
	if err != nil {
		t.Fatal(err)
	}
	s.finishBuildTask(task.ID, &info, []byte("build log"), path, nil)
	detailPath := fmt.Sprintf("task?id=%d", task.ID)
	var detail taskCenterDetail
	btExtRequest(t, s, "GET", detailPath, nil, 200, &detail)
	if detail.Build == nil || !detail.Build.Artifact || detail.CanCancel || detail.Log != "build log" {
		t.Fatalf("build detail: %+v", detail)
	}
	app := newWebApp()
	s.RegAPI(app.Group("/api/dev"))
	artifactPath := fmt.Sprintf("/api/dev/task_artifact?id=%d", task.ID)
	rsp, err := app.Test(httptest.NewRequest("GET", artifactPath, nil))
	if err != nil {
		t.Fatal(err)
	}
	payload, readErr := io.ReadAll(rsp.Body)
	rsp.Body.Close()
	if readErr != nil || rsp.StatusCode != 200 || string(payload) != "binary" {
		t.Fatalf("download: %d %q %v", rsp.StatusCode, payload, readErr)
	}
	if err := os.WriteFile(path, []byte("replacement"), 0600); err != nil {
		t.Fatal(err)
	}
	btExtRequest(t, s, "GET", strings.TrimPrefix(artifactPath, "/api/dev/"), nil, 404, nil)
	btExtRequest(t, s, "POST", "cancel_task", map[string]int64{"task_id": task.ID}, 409, nil)
	raw, err := json.Marshal(detail)
	if err != nil || strings.Contains(string(raw), info.Target) {
		t.Fatal("build details exposed its storage path")
	}
}
