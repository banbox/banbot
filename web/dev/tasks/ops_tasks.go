package tasks

import (
	"context"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/op"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/gofiber/fiber/v2"
)

// taskListIn filters the task center list.
type taskListIn struct {
	Mode   string `json:"mode,omitempty" query:"mode" jsonschema:"Filter by data_download, data_import, build, backtest, optimize or script_run"`
	Status int64  `json:"status,omitempty" query:"status" jsonschema:"Task status code, or zero for all statuses"`
	op.PageIn
}

func (in *taskListIn) Validate() error {
	switch {
	case in.Mode != "" && !common.TaskCenterMode(in.Mode):
		return op.Invalid("mode", "unknown task center mode")
	case in.Status < 0 || in.Status > btStatusInterrupted:
		return op.Invalid("status", "unknown task status")
	}
	return nil
}

// taskIDIn names one task center task.
type taskIDIn struct {
	ID int64 `json:"task_id" query:"id" validate:"required,gt=0" jsonschema:"Task ID"`
}

// cancelIn names the task to cancel.
type cancelIn struct {
	ID int64 `json:"task_id" validate:"required,gt=0" jsonschema:"Task ID"`
}

// taskStatusOut is the compact status of one task.
type taskStatusOut struct {
	ID        int64   `json:"id"`
	Mode      string  `json:"mode"`
	Status    int64   `json:"status"`
	Stage     string  `json:"stage"`
	Progress  float64 `json:"progress"`
	CreatedMS int64   `json:"created_at_ms"`
}

func (t taskStatusOut) RefTaskID() int64 { return t.ID }

func (c cancelOut) RefTaskID() int64 { return c.ID }

type cancelOut struct {
	ID       int64  `json:"id"`
	Status   int64  `json:"status"`
	Stage    string `json:"stage"`
	Terminal bool   `json:"terminal"`
}

// taskOps are the task center operations.
func (s *Handlers) taskOps() []op.Op {
	return []op.Op{
		op.Operation[*Handlers, taskListIn, op.Page[taskCenterRow]]{
			Meta: op.Meta{Name: "list_tasks", Path: "/tasks", Level: op.Read, Idempotent: true,
				Summary: "List task center status across research, builds, downloads, and imports",
				Paging:  &op.Paging{Max: 100, Default: 30}},
			Handle: func(ctx context.Context, s *Handlers, in taskListIn) (op.Page[taskCenterRow], error) {
				return s.listCenterTasks(ctx, in)
			},
		}.Bind(s),
		op.Operation[*Handlers, taskIDIn, taskCenterDetail]{
			Meta: op.Meta{Name: "get_center_task", Path: "/task", Level: op.Read, Idempotent: true, NoStore: true, NoMCP: true,
				Summary: "Read the detail of one task center task, including its log tail"},
			Handle: func(ctx context.Context, s *Handlers, in taskIDIn) (taskCenterDetail, error) {
				return s.centerTaskDetail(ctx, in.ID)
			},
		}.Bind(s),
		op.Operation[*Handlers, taskIDIn, taskStatusOut]{
			Meta: op.Meta{Name: "get_task_center_status", Level: op.Read, Idempotent: true,
				Summary: "Read task center status for a task ID, including builds and imports"},
			Handle: func(ctx context.Context, s *Handlers, in taskIDIn) (taskStatusOut, error) {
				return s.mcpCenterTaskStatus(ctx, in.ID)
			},
		}.Bind(s),
		op.Operation[*Handlers, cancelIn, cancelOut]{
			Meta: op.Meta{Name: "cancel_task", Method: "POST", Path: "/cancel_task", Level: op.Run, Exposure: op.ExposeLocal | op.ExposeRemote,
				Summary: "Cancel a running research, download, import or script task"},
			Handle: func(ctx context.Context, s *Handlers, in cancelIn) (cancelOut, error) {
				return s.cancelCenterTask(ctx, in.ID)
			},
		}.Bind(s),
	}
}

func (s *Handlers) listCenterTasks(ctx context.Context, in taskListIn) (op.Page[taskCenterRow], error) {
	before, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return op.Page[taskCenterRow]{}, err
	}
	_, conn, connErr := s.Conn()
	if connErr != nil {
		return op.Page[taskCenterRow]{}, mcpCenterTasksUnavailable()
	}
	defer conn.Close()
	list, err := tasks.ListCenter(ctx, conn.DB, tasks.ListQuery{Mode: in.Mode, Status: in.Status, Before: before, Limit: in.Limit + 1})
	if err != nil {
		return op.Page[taskCenterRow]{}, mcpCenterTasksUnavailable()
	}
	return op.NewPage(list, in.Limit, func(last taskCenterRow) string { return op.IntCursor(last.ID) }), nil
}

func (s *Handlers) centerTaskDetail(ctx context.Context, id int64) (taskCenterDetail, error) {
	task, err := s.LookupCenterTask(ctx, id)
	if err != nil {
		return taskCenterDetail{}, err
	}
	view := taskCenterDetail{taskCenterRow: tasks.RowOf(task)}
	switch task.Mode {
	case "backtest", common.OptimizeMode:
		view.CanCancel = s.Sched.CanCancelLocked(task)
		view.Error = tasks.Failure(task)
		view.Log, view.LogPartial = s.researchTaskLog(task)
	case scriptRunMode:
		sv := scriptRunView(task)
		view.Script, view.CanCancel = &sv.Info, s.canCancelScriptRun(task.ID)
		if sv.Info.Error != nil {
			view.Error = sv.Info.Error.Message
		}
	case common.BuildTaskMode:
		view.Build, view.Error, view.Log, view.LogPartial = s.buildTaskDetails(task)
	case common.McpDownloadMode, common.DataImportMode:
		view.Maintenance = s.maintenanceTaskDetails(task)
		view.CanCancel = s.canCancelMaintenanceTask(task.ID)
		if view.Maintenance != nil {
			view.Maintenance.Failure = tasks.SafeText(view.Maintenance.Failure)
			view.Maintenance.Archive = tasks.SafeText(view.Maintenance.Archive)
		}
	}
	return view, nil
}

func (s *Handlers) cancelCenterTask(ctx context.Context, id int64) (cancelOut, error) {
	task, err := s.LookupCenterTask(ctx, id)
	if err != nil {
		return cancelOut{}, err
	}
	switch task.Mode {
	case "backtest", common.OptimizeMode:
		task, err = s.CancelResearchTask(ctx, task.ID, task.Mode)
	case common.McpDownloadMode, common.DataImportMode:
		task, err = s.cancelMaintenanceTask(ctx, task.ID, task.Mode)
	case scriptRunMode:
		var view *ScriptRunView
		if view, err = s.CancelScriptRun(ctx, task.ID); err == nil {
			task.Status = view.Status
		}
	default:
		return cancelOut{}, fiber.NewError(fiber.StatusConflict, "this task does not support cancellation")
	}
	if err != nil {
		return cancelOut{}, err
	}
	stage, terminal := mcpTaskLifecycle(task.Status)
	return cancelOut{ID: task.ID, Status: task.Status, Stage: stage, Terminal: terminal}, nil
}
