package data

import (
	"context"
	"encoding/json"
	"github.com/banbox/banbot/web/base"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	wtask "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/web/dev/common"

	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/web/op"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

func TestMaintenanceImportCancellation(t *testing.T) {
	dir := t.TempDir()
	s := newTestDevServer(dir)
	defer func() { s.Stop(); s.Join() }()
	bindTestMarkets(s, fakeVenue("fixture", banexg.MarketSpot))
	started := make(chan struct{})
	s.maintenance = func(ctx context.Context, _ *data.RuntimeDeps, args *DataToolsArgs, progress *cliui.StagedPrg) *errs.Error {
		args.ReportMaintenanceStage(common.MaintenanceImporting)
		progress.SetProgress("kline", 0.5)
		args.AddMaintenanceRecords(22)
		args.ReportMaintenanceStage(common.MaintenanceUpdatingRanges)
		close(started)
		<-ctx.Done()
		args.AddMaintenanceRecords(3)
		return errs.New(errs.CodeRunTime, ctx.Err())
	}
	args := map[string]any{"action": "import", "folder": "/tmp/task-archive"}
	preview := submitMaintenanceHTTP(t, s, args)
	if preview.Code != 401 || preview.TaskID != 0 {
		t.Fatalf("unexpected preview: %+v", preview)
	}
	args["force"] = true
	result := submitMaintenanceHTTP(t, s, args)
	if result.Code != 200 || result.TaskID == 0 {
		t.Fatalf("unexpected submission: %+v", result)
	}
	<-started

	task := readMaintenanceTask(t, s, result.TaskID)
	details := s.MaintenanceTaskDetails(task)
	if task.Mode != common.DataImportMode || task.Progress != 0.375 || details.Stage != "updating_ranges" ||
		details.Records == nil || *details.Records != 22 || details.Archive != "task-archive" || !s.CanCancelMaintenanceTask(task.ID) {
		t.Fatalf("unexpected running task: %+v, details: %+v", task, details)
	}
	other := newTestDevServer(dir)
	defer other.Stop()
	if _, err := other.CancelMaintenanceTask(t.Context(), task.ID, common.DataImportMode); !hasFiberStatus(err, fiber.StatusConflict) {
		t.Fatalf("foreign server cancelled an active task: %v", err)
	}
	if _, err := s.CancelMaintenanceTask(t.Context(), task.ID, common.McpDownloadMode); !hasFiberStatus(err, fiber.StatusNotFound) {
		t.Fatalf("wrong mode matched: %v", err)
	}
	cancelled, err := s.CancelMaintenanceTask(t.Context(), task.ID, common.DataImportMode)
	if err != nil || cancelled.Status != wtask.StatusCancelled {
		t.Fatalf("cancel import: %+v, %v", cancelled, err)
	}
	s.Join()
	task, err = other.CancelMaintenanceTask(t.Context(), task.ID, "")
	if err != nil || task.Status != wtask.StatusCancelled || other.CanCancelMaintenanceTask(task.ID) {
		t.Fatalf("replay cancellation: %+v, %v", task, err)
	}
	details = other.MaintenanceTaskDetails(task)
	if details.Records == nil || *details.Records != 25 || task.Progress != 0.375 || details.Failure != "" ||
		!slices.Equal(details.Events, []string{"preparing", "importing", "updating_ranges", "cancelled"}) {
		t.Fatalf("unexpected cancellation telemetry: %+v, details: %+v", task, details)
	}
}

func TestMaintenanceDownloadFailure(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer func() { s.Stop(); s.Join() }()
	bindTestMarkets(s, fakeVenue("fixture", banexg.MarketSpot))
	s.maintenance = func(_ context.Context, _ *data.RuntimeDeps, args *DataToolsArgs, progress *cliui.StagedPrg) *errs.Error {
		args.ReportMaintenanceStage(common.MaintenanceDownloading)
		progress.SetProgress("downKline", 0.2)
		args.AddMaintenanceRecords(7)
		return errs.NewMsg(core.ErrDbExecFail, "internal database diagnostic")
	}
	args := map[string]any{"action": "download", "force": true, "market": "fixture_spot", "pairs": []string{"BTC/USDT"},
		"periods": []string{"1m"}, "startMs": 60000, "endMs": 180000}
	result := submitMaintenanceHTTP(t, s, args)
	if result.Code != 200 || result.TaskID == 0 {
		t.Fatalf("unexpected submission: %+v", result)
	}
	s.Join()
	task := readMaintenanceTask(t, s, result.TaskID)
	details := s.MaintenanceTaskDetails(task)
	if task.Mode != common.McpDownloadMode || task.Status != ormu.BtStatusFail || task.Progress != 0.2 ||
		details.Stage != "downloading" || details.Records == nil || *details.Records != 7 ||
		details.FailureCode != "storage" || details.Failure != "Market data storage operation failed" ||
		!slices.Equal(details.Events, []string{"preparing", "downloading", "failed"}) {
		t.Fatalf("unexpected failed task: %+v, details: %+v", task, details)
	}
}

func TestMaintenanceMCPDownloadPersistsSuccessAndIdempotency(t *testing.T) {
	dir := t.TempDir()
	s := newTestDevServer(dir)
	defer func() { s.Stop(); s.Join() }()
	bindTestMarkets(s, fakeVenue("fixture", banexg.MarketSpot))
	s.maintenance = func(_ context.Context, _ *data.RuntimeDeps, args *DataToolsArgs, progress *cliui.StagedPrg) *errs.Error {
		args.ReportMaintenanceStage(common.MaintenanceDownloading)
		progress.SetProgress("downKline", 0.5)
		args.AddMaintenanceRecords(7)
		args.AddMaintenanceRecords(5)
		return nil
	}
	args := mcpDownloadArgs{Key: "persisted-download", Market: "fixture_spot",
		Pairs: []string{"BTC/USDT"}, Periods: []string{"1m"}, StartMS: 60000, EndMS: 180000}
	var source mcp.Source
	if _, err := s.mcpDownload(t.Context(), args, &source); err != nil || source.TaskID == nil {
		t.Fatalf("submit MCP download: %+v, %v", source, err)
	}
	s.Join()

	reopened := newTestDevServer(dir)
	defer reopened.Stop()
	var replay mcp.Source
	if _, err := reopened.mcpDownload(t.Context(), args, &replay); err != nil || replay.TaskID == nil || *replay.TaskID != *source.TaskID {
		t.Fatalf("replay MCP download: %+v, %v", replay, err)
	}
	args.EndMS++
	if _, err := reopened.mcpDownload(t.Context(), args, &mcp.Source{}); err == nil {
		t.Fatal("MCP replay accepted changed arguments")
	}
	task := readMaintenanceTask(t, reopened, *source.TaskID)
	details := reopened.MaintenanceTaskDetails(task)
	if task.Status != ormu.BtStatusDone || task.Progress != 1 || details.Stage != "completed" ||
		details.Records == nil || *details.Records != 12 ||
		!slices.Equal(details.Events, []string{"preparing", "downloading", "completed"}) {
		t.Fatalf("unexpected completed task: %+v, details: %+v", task, details)
	}
}

func submitMaintenanceHTTP(t *testing.T, s *Handlers, args map[string]any) maintenanceHTTPResult {
	t.Helper()
	app := fiber.New()
	op.Fiber(app, op.FiberOptions{Principal: base.OwnerPrincipal}, s.RunDataToolOp())
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/data_tools", strings.NewReader(string(raw)))
	req.Header.Set("Content-Type", "application/json")
	// fiber's default 1s Test timeout fails a submission that creates the task database and its lock files when the
	// machine is loaded; the submission itself does not wait on anything, so the go test deadline is the only bound.
	resp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict {
		// the plan awaits confirmation (repeat with force)
		return maintenanceHTTPResult{Code: 401}
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("submit HTTP status: %d", resp.StatusCode)
	}
	result := maintenanceHTTPResult{Code: 200}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	return result
}

func readMaintenanceTask(t *testing.T, s *Handlers, id int64) *ormu.Task {
	t.Helper()
	q, conn, err := s.Conn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	task, readErr := q.GetTask(t.Context(), id)
	if readErr != nil {
		t.Fatal(readErr)
	}
	return task
}

func hasFiberStatus(err error, code int) bool {
	fiberErr, ok := err.(*fiber.Error)
	return ok && fiberErr.Code == code
}

type maintenanceHTTPResult struct {
	Code   int   `json:"code"`
	TaskID int64 `json:"task_id"`
}

func TestHandleDataToolsReleasesAdmissionAfterExchangeFailure(t *testing.T) {
	app := fiber.New()
	server := newServer(nil)
	op.Fiber(app, op.FiberOptions{Principal: base.OwnerPrincipal}, server.RunDataToolOp())
	req := httptest.NewRequest("POST", "/data_tools", strings.NewReader(`{"action":"download","market":"missing-market","pairs":["BTC/USDT"],"periods":["1m"],"startMs":1,"endMs":2,"force":true}`))
	req.Header.Set("Content-Type", "application/json")
	if _, err := app.Test(req, -1); err != nil {
		t.Fatalf("data tools request failed: %v", err)
	}

	if server.Tools.Running {
		t.Fatal("data tools admission remained claimed after synchronous failure")
	}
}

// A failed export must end as a failed task with a reason, and a folder that already holds an archive is refused
// up front instead of after "task started".
func TestMaintenanceExportFailureIsATaskStatus(t *testing.T) {
	dir := t.TempDir()
	s := newTestDevServer(dir)
	defer func() { s.Stop(); s.Join() }()
	s.maintenance = func(_ context.Context, _ *data.RuntimeDeps, args *DataToolsArgs, _ *cliui.StagedPrg) *errs.Error {
		args.ReportMaintenanceStage(common.MaintenanceExporting)
		return errs.NewMsg(core.ErrBadConfig, "internal export diagnostic")
	}
	args := map[string]any{"action": "export", "force": true, "folder": "out"}
	result := submitMaintenanceHTTP(t, s, args)
	if result.Code != 200 || result.TaskID == 0 {
		t.Fatalf("unexpected submission: %+v", result)
	}
	s.Join()
	task := readMaintenanceTask(t, s, result.TaskID)
	details := s.MaintenanceTaskDetails(task)
	if task.Mode != common.DataExportMode || task.Status != ormu.BtStatusFail || details.Archive != "out" ||
		details.FailureCode != "export_invalid" || !slices.Equal(details.Events, []string{"preparing", "exporting", "failed"}) {
		t.Fatalf("unexpected failed export: %+v, details: %+v", task, details)
	}
}
