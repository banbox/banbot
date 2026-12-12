package dev

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

const (
	mcpDownloadMode = "data_download"
	dataImportMode  = "data_import"

	MaintenanceDownloading    = "downloading"
	MaintenanceImporting      = "importing"
	MaintenanceUpdatingRanges = "updating_ranges"
)

type taskCenterMaintenance struct {
	Stage       string   `json:"stage"`
	Records     *int64   `json:"records,omitempty"`
	UpdatedAt   int64    `json:"updated_at"`
	Failure     string   `json:"failure,omitempty"`
	FailureCode string   `json:"failure_code,omitempty"`
	Market      string   `json:"market,omitempty"` // market label
	Venue       string   `json:"venue,omitempty"`  // data venue of the market
	Archive     string   `json:"archive,omitempty"`
	Events      []string `json:"events,omitempty"`
}

func isMaintenanceMode(mode string) bool {
	return mode == mcpDownloadMode || mode == dataImportMode
}

func maintenanceTaskParams(args *DataToolsArgs) (ormu.AddTaskParams, *taskCenterMaintenance) {
	mode := mcpDownloadMode
	switch args.Action {
	case "import":
		mode = dataImportMode
	case "download":
	default:
		return ormu.AddTaskParams{}, nil
	}
	now := btime.UTCStamp()
	details := &taskCenterMaintenance{
		Stage: "preparing", Records: new(int64), UpdatedAt: now,
		Market: args.Market, Venue: exg.VenueID(args.Exg),
		Events: []string{"preparing"},
	}
	if mode == dataImportMode {
		details.Archive = filepath.Base(args.Folder)
	}
	return ormu.AddTaskParams{
		Mode: mode, Status: ormu.BtStatusRunning, CreateAt: now, StartAt: args.StartMs, StopAt: args.EndMs,
		Pairs: strings.Join(args.Pairs, ","), Periods: strings.Join(args.Periods, ","), Info: details.encode(),
	}, details
}

func (m *taskCenterMaintenance) encode() string {
	raw, _ := json.Marshal(m)
	return string(raw)
}

func (m *taskCenterMaintenance) addEvent(event string) {
	const limit = 8
	if len(m.Events) > 0 && m.Events[len(m.Events)-1] == event {
		return
	}
	m.Events = append(m.Events, event)
	m.Events = m.Events[max(0, len(m.Events)-limit):]
}

func (s *DevServer) maintenanceTaskDetails(task *ormu.Task) *taskCenterMaintenance {
	if task == nil || !isMaintenanceMode(task.Mode) {
		return nil
	}
	details := &taskCenterMaintenance{UpdatedAt: task.CreateAt}
	_ = json.Unmarshal([]byte(task.Info), details)
	if task.Status == btStatusInterrupted {
		details.addEvent("interrupted")
	}
	if details.Stage == "" {
		switch task.Status {
		case ormu.BtStatusDone:
			details.Stage = "completed"
		case ormu.BtStatusRunning:
			details.Stage = MaintenanceDownloading
		default:
			details.Stage = "preparing"
		}
	}
	return details
}

// The maintenance manager serializes worker telemetry, cancellation and final
// status updates. SQLite updates also guard against a changed task status.
type maintenanceRun struct {
	server  *DevServer
	task    ormu.Task
	details *taskCenterMaintenance
	cancel  context.CancelFunc
}

func (s *DevServer) trackMaintenanceTask(task *ormu.Task, details *taskCenterMaintenance, cancel context.CancelFunc) *maintenanceRun {
	run := &maintenanceRun{server: s, task: *task, details: details, cancel: cancel}
	s.dataTools.taskMu.Lock()
	s.dataTools.task = run
	s.dataTools.taskMu.Unlock()
	return run
}

func (r *maintenanceRun) stage(stage string) {
	switch stage {
	case MaintenanceDownloading, MaintenanceImporting, MaintenanceUpdatingRanges:
	default:
		return
	}
	r.server.dataTools.taskMu.Lock()
	defer r.server.dataTools.taskMu.Unlock()
	if r.task.Status != ormu.BtStatusRunning || r.details.Stage == stage {
		return
	}
	r.details.Stage = stage
	r.details.addEvent(stage)
	r.saveTelemetry(true)
}

func (r *maintenanceRun) progress(progress float64) {
	r.server.dataTools.taskMu.Lock()
	defer r.server.dataTools.taskMu.Unlock()
	if r.task.Status != ormu.BtStatusRunning || !(progress > r.task.Progress && progress <= 1) {
		return
	}
	r.task.Progress = progress
	r.saveTelemetry(false)
}

func (r *maintenanceRun) records(count int64) {
	if count <= 0 {
		return
	}
	r.server.dataTools.taskMu.Lock()
	defer r.server.dataTools.taskMu.Unlock()
	*r.details.Records += count
	if r.task.Status == ormu.BtStatusRunning {
		r.saveTelemetry(false)
	}
}

func (r *maintenanceRun) saveTelemetry(force bool) {
	if !force && btime.UTCStamp()-r.details.UpdatedAt < 1000 {
		return
	}
	r.saveFromWorker(r.task.Status)
}

func (r *maintenanceRun) saveFromWorker(status int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.save(ctx, status); err != nil {
		r.server.logger().Error("save maintenance task", zap.Int64("task_id", r.task.ID), zap.Error(err))
	}
}

func (r *maintenanceRun) save(ctx context.Context, status int64) error {
	_, conn, connErr := r.server.Conn()
	if connErr != nil {
		return connErr
	}
	defer conn.Close()
	details := *r.details
	details.UpdatedAt = btime.UTCStamp()
	switch status {
	case btStatusCancelled:
		details.addEvent("cancelled")
	case ormu.BtStatusFail:
		details.addEvent("failed")
	case ormu.BtStatusDone:
		details.addEvent("completed")
	}
	info := details.encode()
	res, err := conn.ExecContext(ctx, `UPDATE task SET status=?, progress=?, info=? WHERE id=? AND mode=? AND status=?`,
		status, r.task.Progress, info, r.task.ID, r.task.Mode, r.task.Status)
	if err != nil {
		return err
	}
	changed, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if changed == 0 {
		return fiber.NewError(fiber.StatusConflict, "maintenance task status changed")
	}
	r.task.Status, r.task.Info = status, info
	*r.details = details
	return nil
}

func (r *maintenanceRun) finish(ctxErr error, runErr *errs.Error) {
	manager := &r.server.dataTools
	manager.taskMu.Lock()
	defer manager.taskMu.Unlock()
	defer func() { manager.task = nil }()

	status := int64(ormu.BtStatusDone)
	switch {
	case r.task.Status == btStatusCancelled || ctxErr != nil:
		status = btStatusCancelled
	case runErr != nil:
		status = ormu.BtStatusFail
		r.details.FailureCode, r.details.Failure = maintenanceFailure(r.task.Mode, runErr.Code)
	default:
		r.task.Progress = 1
		r.details.Stage = "completed"
	}
	r.saveFromWorker(status)
}

func maintenanceFailure(mode string, code int) (string, string) {
	if mode == dataImportMode {
		switch code {
		case errs.CodeIOReadFail:
			return "archive_read", "Could not read the import archive"
		case errs.CodeUnmarshalFail, core.ErrBadConfig:
			return "archive_invalid", "The import archive is invalid or incompatible"
		}
	}
	switch code {
	case core.ErrDbConnFail, core.ErrDbReadFail, core.ErrDbExecFail:
		return "storage", "Market data storage operation failed"
	case errs.CodeNetFail, errs.CodeRateLimit, errs.CodeConnectFail, errs.CodeServerError, errs.CodeInvalidResponse, errs.CodeUnauthorized, errs.CodeForbidden:
		return "exchange", "The exchange request failed"
	case errs.CodeParamRequired, errs.CodeParamInvalid, errs.CodeSymbolInvalid, errs.CodeUnsupportMarket, errs.CodeInvalidTimeFrame:
		return "selection", "Check the selected market, symbols, and timeframes"
	case core.ErrTimeout, errs.CodeTimeout:
		return "timeout", "The operation timed out"
	default:
		return "unknown", "Maintenance task failed. See developer logs for details."
	}
}

func (s *DevServer) canCancelMaintenanceTask(id int64) bool {
	s.dataTools.taskMu.Lock()
	defer s.dataTools.taskMu.Unlock()
	run := s.dataTools.task
	return run != nil && run.task.ID == id && run.task.Status == ormu.BtStatusRunning
}

func (s *DevServer) cancelMaintenanceTask(ctx context.Context, id int64, mode string) (*ormu.Task, error) {
	s.dataTools.taskMu.Lock()
	defer s.dataTools.taskMu.Unlock()
	q, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	task, err := q.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || err == nil && (!isMaintenanceMode(task.Mode) || (mode != "" && mode != task.Mode)) {
		return nil, fiber.NewError(fiber.StatusNotFound, "maintenance task not found")
	}
	if err != nil {
		return nil, err
	}
	if task.Status == btStatusCancelled {
		return task, nil
	}
	run := s.dataTools.task
	if task.Status != ormu.BtStatusRunning || run == nil || run.task.ID != task.ID {
		return nil, fiber.NewError(fiber.StatusConflict, "maintenance task is not running on this server")
	}
	if err := run.save(ctx, btStatusCancelled); err != nil {
		return nil, err
	}
	run.cancel()
	result := run.task
	return &result, nil
}

type downloadTaskIn struct {
	ID int64 `json:"id" query:"id" validate:"required,gt=0" jsonschema:"Download task ID"`
}

type downloadTaskOut struct {
	ID          int64                  `json:"id"`
	Status      int64                  `json:"status"`
	Progress    float64                `json:"progress"`
	Pairs       string                 `json:"pairs"`
	Periods     string                 `json:"periods"`
	CreateAt    int64                  `json:"createAt"`
	StartAt     int64                  `json:"startAt"`
	StopAt      int64                  `json:"stopAt"`
	Maintenance *taskCenterMaintenance `json:"maintenance"`
}

func (s *DevServer) getDownloadTask(ctx context.Context, in downloadTaskIn) (downloadTaskOut, error) {
	task, err := s.mcpTask(ctx, in.ID, &mcp.Source{}, false)
	if err != nil {
		var toolErr *mcp.ToolError
		if errors.As(err, &toolErr) && toolErr.Stage == "lookup" {
			return downloadTaskOut{}, fiber.ErrNotFound
		}
		return downloadTaskOut{}, err
	}
	if task.Mode != mcpDownloadMode {
		return downloadTaskOut{}, fiber.ErrNotFound
	}
	return downloadTaskOut{ID: task.ID, Status: task.Status, Progress: task.Progress, Pairs: task.Pairs, Periods: task.Periods,
		CreateAt: task.CreateAt, StartAt: task.StartAt, StopAt: task.StopAt, Maintenance: s.maintenanceTaskDetails(task)}, nil
}
