package dev

import (
	"context"
	"database/sql"
	"errors"
	"time"

	tasks "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

const (
	mcpDownloadMode = tasks.ModeDownload
	dataImportMode  = tasks.ModeImport

	MaintenanceDownloading    = tasks.MaintenanceDownloading
	MaintenanceImporting      = tasks.MaintenanceImporting
	MaintenanceUpdatingRanges = tasks.MaintenanceUpdatingRanges
)

type taskCenterMaintenance = tasks.Maintenance

func isMaintenanceMode(mode string) bool { return tasks.IsMaintenanceMode(mode) }

func maintenanceTaskParams(args *DataToolsArgs) (ormu.AddTaskParams, *taskCenterMaintenance) {
	switch args.Action {
	case "import", "download":
	default:
		return ormu.AddTaskParams{}, nil
	}
	return tasks.NewMaintenance(tasks.MaintenanceSpec{Import: args.Action == "import", Market: args.Market,
		Venue: exg.VenueID(args.Exg), Folder: args.Folder, Pairs: args.Pairs, Periods: args.Periods,
		StartMS: args.StartMs, EndMS: args.EndMs})
}

func (s *DevServer) maintenanceTaskDetails(task *ormu.Task) *taskCenterMaintenance {
	return tasks.MaintenanceOf(task)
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
	r.details.AddEvent(stage)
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
		details.AddEvent("cancelled")
	case ormu.BtStatusFail:
		details.AddEvent("failed")
	case ormu.BtStatusDone:
		details.AddEvent("completed")
	}
	info := details.Encode()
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
		r.details.FailureCode, r.details.Failure = tasks.MaintenanceFailure(r.task.Mode, runErr.Code)
	default:
		r.task.Progress = 1
		r.details.Stage = "completed"
	}
	r.saveFromWorker(status)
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
