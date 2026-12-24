// Package tasks serves the developer Web task center: the unified task list, details and cancellation across
// backtests, optimizations, builds, script runs and data maintenance.
package tasks

import (
	"context"
	"database/sql"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	ddata "github.com/banbox/banbot/web/dev/data"
	dedit "github.com/banbox/banbot/web/dev/editor"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/gofiber/fiber/v2"
)

// Handlers serves the task center over the shared core and the domains that own task kinds.
type Handlers struct {
	*common.Core
	data   *ddata.Handlers
	editor *dedit.Handlers
}

// New binds the task center.
func New(c *common.Core, d *ddata.Handlers, e *dedit.Handlers) *Handlers {
	return &Handlers{Core: c, data: d, editor: e}
}

// taskListIn filters and pages the task center list.
type taskListIn struct {
	tasks.ListArgs
	op.PageIn
}

func (in *taskListIn) Validate() error {
	if field, reason := in.Problem(common.TaskCenterMode); field != "" {
		return op.Invalid(field, reason)
	}
	return nil
}

// taskIDIn names one task center task.
type taskIDIn struct {
	ID int64 `json:"task_id" query:"id" validate:"required,gt=0" jsonschema:"Task ID"`
}

type taskCenterDetail struct {
	tasks.Row
	CanCancel   bool                         `json:"canCancel"`
	Error       string                       `json:"error,omitempty"`
	Log         string                       `json:"log,omitempty"`
	LogPartial  bool                         `json:"logPartial,omitempty"`
	Build       *common.TaskCenterBuild      `json:"build,omitempty"`
	Maintenance *ddata.TaskCenterMaintenance `json:"maintenance,omitempty"`
	Script      *dedit.ScriptRunInfo         `json:"script,omitempty"`
}

// RegTaskCenterAPI mounts the build artifact download.
func (s *Handlers) RegTaskCenterAPI(api fiber.Router) {
	devapi.MountOps(api, []op.Op{s.editor.BuildArtifactOp()})
}

// RegisterMCPTaskCenter serves the task center status resource.
func (s *Handlers) RegisterMCPTaskCenter(r *mcp.Registry) {
	devapi.RegisterCenterResource(r, s.LookupCenterTask)
}

// TaskOps are the task center operations.
func (s *Handlers) TaskOps() []op.Op {
	return []op.Op{
		op.Operation[*Handlers, taskListIn, op.Page[tasks.Row]]{
			Meta: op.Meta{Name: "list_tasks", Path: "/tasks", Level: op.Read, Idempotent: true,
				Summary: "List task center status across research, builds, downloads, and imports",
				Paging:  &op.Paging{Max: 100, Default: 30}},
			Handle: func(ctx context.Context, s *Handlers, in taskListIn) (op.Page[tasks.Row], error) {
				before, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[tasks.Row]{}, err
				}
				_, conn, connErr := s.Conn()
				if connErr != nil {
					return op.Page[tasks.Row]{}, devapi.CenterUnavailable()
				}
				defer conn.Close()
				list, err := tasks.ListCenter(ctx, conn.DB, tasks.ListQuery{Mode: in.Mode, Status: in.Status, Before: before, Limit: in.Limit + 1})
				if err != nil {
					return op.Page[tasks.Row]{}, devapi.CenterUnavailable()
				}
				addRunProgress(ctx, conn.DB, list)
				return op.NewPage(list, in.Limit, func(last tasks.Row) string { return op.IntCursor(last.ID) }), nil
			},
		}.Bind(s),
		op.Operation[*Handlers, taskIDIn, taskCenterDetail]{
			Meta: op.Meta{Name: "get_center_task", Path: "/task", Level: op.Read, Idempotent: true, NoStore: true, NoMCP: true,
				Summary: "Read the detail of one task center task, including its log tail"},
			Handle: func(ctx context.Context, s *Handlers, in taskIDIn) (taskCenterDetail, error) {
				return s.centerTaskDetail(ctx, in.ID)
			},
		}.Bind(s),
		op.Operation[*Handlers, taskIDIn, tasks.StatusOut]{
			Meta: op.Meta{Name: "get_task_center_status", Level: op.Read, Idempotent: true,
				Summary: "Read only the status fields of any task, including builds and imports. For a research task (backtest, optimization, download) poll get_task instead"},
			Handle: func(ctx context.Context, s *Handlers, in taskIDIn) (tasks.StatusOut, error) {
				return devapi.CenterStatus(ctx, s.LookupCenterTask, in.ID)
			},
		}.Bind(s),
		op.Operation[*Handlers, taskIDIn, common.CancelOut]{
			Meta: op.Meta{Name: "cancel_task", Method: "POST", Path: "/cancel_task", Level: op.Run, Exposure: op.ExposeLocal | op.ExposeRemote,
				Summary: "Cancel a running research, download, import or script task"},
			Handle: func(ctx context.Context, s *Handlers, in taskIDIn) (common.CancelOut, error) {
				return s.cancelCenterTask(ctx, in.ID)
			},
		}.Bind(s),
	}
}

// addRunProgress fills in the passage of time of the running rows; a row that cannot be read stays without it.
func addRunProgress(ctx context.Context, db *sql.DB, rows []tasks.Row) {
	now := btime.UTCStamp()
	for i := range rows {
		if rows[i].Status != ormu.BtStatusRunning {
			continue
		}
		task, err := ormu.New(db).GetTask(ctx, rows[i].ID)
		if err != nil {
			continue
		}
		started, err := tasks.RunStart(ctx, db, task.ID)
		if err != nil {
			continue
		}
		rows[i].Run = report.ProgressOf(task, started, now)
	}
}

func (s *Handlers) centerTaskDetail(ctx context.Context, id int64) (taskCenterDetail, error) {
	task, err := s.LookupCenterTask(ctx, id)
	if err != nil {
		return taskCenterDetail{}, err
	}
	view := taskCenterDetail{Row: tasks.RowOf(task)}
	if task.Status == ormu.BtStatusRunning {
		if _, conn, connErr := s.Conn(); connErr == nil {
			if started, err := tasks.RunStart(ctx, conn.DB, task.ID); err == nil {
				view.Run = report.ProgressOf(task, started, btime.UTCStamp())
			}
			conn.Close()
		}
	}
	switch task.Mode {
	case "backtest", common.OptimizeMode:
		view.CanCancel = s.Sched.CanCancelLocked(task)
		view.Error = tasks.Failure(task)
		view.Log, view.LogPartial = tasks.ResearchLog(s.DataDir(), task)
	case dedit.ScriptRunMode:
		sv := dedit.ScriptRunViewOf(task)
		view.Script, view.CanCancel = &sv.Info, s.editor.CanCancelScriptRun(task.ID)
		if sv.Info.Error != nil {
			view.Error = sv.Info.Error.Message
		}
	case common.BuildTaskMode:
		view.Build, view.Error, view.Log, view.LogPartial = s.editor.BuildTaskDetails(task)
	case common.McpDownloadMode, common.DataImportMode, common.DataExportMode:
		view.Maintenance = s.data.MaintenanceTaskDetails(task)
		view.CanCancel = s.data.CanCancelMaintenanceTask(task.ID)
		if view.Maintenance != nil {
			view.Maintenance.Failure = tasks.SafeText(view.Maintenance.Failure)
			view.Maintenance.Archive = tasks.SafeText(view.Maintenance.Archive)
		}
	}
	return view, nil
}

func (s *Handlers) cancelCenterTask(ctx context.Context, id int64) (common.CancelOut, error) {
	task, err := s.LookupCenterTask(ctx, id)
	if err != nil {
		return common.CancelOut{}, err
	}
	switch task.Mode {
	case "backtest", common.OptimizeMode:
		task, err = s.CancelResearchTask(ctx, task.ID, task.Mode)
	case common.McpDownloadMode, common.DataImportMode, common.DataExportMode:
		task, err = s.data.CancelMaintenanceTask(ctx, task.ID, task.Mode)
	case dedit.ScriptRunMode:
		var view *dedit.ScriptRunView
		if view, err = s.editor.CancelScriptRun(ctx, task.ID); err == nil {
			task.Status = view.Status
		}
	default:
		return common.CancelOut{}, fiber.NewError(fiber.StatusConflict, "this task does not support cancellation")
	}
	if err != nil {
		return common.CancelOut{}, err
	}
	stage, terminal := tasks.Lifecycle(task.Status)
	return common.CancelOut{ID: task.ID, Status: task.Status, Stage: stage, Terminal: terminal}, nil
}
