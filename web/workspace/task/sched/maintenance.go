package sched

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// maintenanceHost serializes worker telemetry, cancellation and final status updates of the one
// data maintenance run (download or import) executing in this process.
type maintenanceHost struct {
	mu  sync.Mutex
	run *MaintenanceRun
}

// MaintenanceRun is the progress reporter of one running download or import task. SQLite updates
// guard against a changed task status, so a cancelled row is never overwritten.
type MaintenanceRun struct {
	s       *Scheduler
	task    ormu.Task
	details *tasks.Maintenance
	cancel  context.CancelFunc
}

// TrackMaintenance registers task as the maintenance run of this process; cancel stops its worker.
func (s *Scheduler) TrackMaintenance(task *ormu.Task, details *tasks.Maintenance, cancel context.CancelFunc) *MaintenanceRun {
	run := &MaintenanceRun{s: s, task: *task, details: details, cancel: cancel}
	s.maint.mu.Lock()
	s.maint.run = run
	s.maint.mu.Unlock()
	return run
}

// Stage records a lifecycle stage change.
func (r *MaintenanceRun) Stage(stage string) {
	switch stage {
	case tasks.MaintenanceDownloading, tasks.MaintenanceImporting, tasks.MaintenanceExporting, tasks.MaintenanceUpdatingRanges:
	default:
		return
	}
	r.s.maint.mu.Lock()
	defer r.s.maint.mu.Unlock()
	if r.task.Status != ormu.BtStatusRunning || r.details.Stage == stage {
		return
	}
	r.details.Stage = stage
	r.details.AddEvent(stage)
	r.saveTelemetry(true)
}

// Progress records a monotonic progress (0..1].
func (r *MaintenanceRun) Progress(progress float64) {
	r.s.maint.mu.Lock()
	defer r.s.maint.mu.Unlock()
	if r.task.Status != ormu.BtStatusRunning || !(progress > r.task.Progress && progress <= 1) {
		return
	}
	r.task.Progress = progress
	r.saveTelemetry(false)
}

// Records adds count processed records.
func (r *MaintenanceRun) Records(count int64) {
	if count <= 0 {
		return
	}
	r.s.maint.mu.Lock()
	defer r.s.maint.mu.Unlock()
	*r.details.Records += count
	if r.task.Status == ormu.BtStatusRunning {
		r.saveTelemetry(false)
	}
}

func (r *MaintenanceRun) saveTelemetry(force bool) {
	if !force && btime.UTCStamp()-r.details.UpdatedAt < 1000 {
		return
	}
	r.saveFromWorker(r.task.Status)
}

func (r *MaintenanceRun) saveFromWorker(status int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.save(ctx, status); err != nil {
		r.s.logger().Error("save maintenance task", zap.Int64("task_id", r.task.ID), zap.Error(err))
	}
}

func (r *MaintenanceRun) save(ctx context.Context, status int64) error {
	_, conn, connErr := r.s.deps.Conn()
	if connErr != nil {
		return connErr
	}
	defer conn.Close()
	details := *r.details
	details.UpdatedAt = btime.UTCStamp()
	switch status {
	case tasks.StatusCancelled:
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
		return &Fault{Kind: ErrConflict, Msg: "maintenance task status changed"}
	}
	r.task.Status, r.task.Info = status, info
	*r.details = details
	return nil
}

// Finish stores the final status: cancelled when the task or its context was, failed with a
// classified failure when runErr is set, otherwise done.
func (r *MaintenanceRun) Finish(ctxErr error, runErr *errs.Error) {
	host := &r.s.maint
	host.mu.Lock()
	defer host.mu.Unlock()
	defer func() { host.run = nil }()

	status := int64(ormu.BtStatusDone)
	switch {
	case r.task.Status == tasks.StatusCancelled || ctxErr != nil:
		status = tasks.StatusCancelled
	case runErr != nil:
		status = ormu.BtStatusFail
		r.details.FailureCode, r.details.Failure = tasks.MaintenanceFailure(r.task.Mode, runErr.Code)
	default:
		r.task.Progress = 1
		r.details.Stage = "completed"
	}
	r.saveFromWorker(status)
}

// CanCancelMaintenance reports whether task id is the running maintenance task of this process.
func (s *Scheduler) CanCancelMaintenance(id int64) bool {
	s.maint.mu.Lock()
	defer s.maint.mu.Unlock()
	run := s.maint.run
	return run != nil && run.task.ID == id && run.task.Status == ormu.BtStatusRunning
}

// CancelMaintenance cancels the running download or import task id (mode "" permits both) and
// stops its worker. Failures are *Fault values (ErrNotFound, ErrConflict).
func (s *Scheduler) CancelMaintenance(ctx context.Context, id int64, mode string) (*ormu.Task, error) {
	s.maint.mu.Lock()
	defer s.maint.mu.Unlock()
	q, conn, connErr := s.deps.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	task, err := q.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || err == nil && (!tasks.IsMaintenanceMode(task.Mode) || (mode != "" && mode != task.Mode)) {
		return nil, &Fault{Kind: ErrNotFound, Msg: "maintenance task not found"}
	}
	if err != nil {
		return nil, err
	}
	if task.Status == tasks.StatusCancelled {
		return task, nil
	}
	run := s.maint.run
	if task.Status != ormu.BtStatusRunning || run == nil || run.task.ID != task.ID {
		return nil, &Fault{Kind: ErrConflict, Msg: "maintenance task is not running on this server"}
	}
	if err := run.save(ctx, tasks.StatusCancelled); err != nil {
		return nil, err
	}
	run.cancel()
	result := run.task
	return &result, nil
}
