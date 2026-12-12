package dev

import (
	"context"

	tasks "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/op"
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
	case in.Mode != "" && !taskCenterMode(in.Mode):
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
func (s *DevServer) taskOps() []op.Op {
	return []op.Op{
		op.Operation[*DevServer, taskListIn, op.Page[taskCenterRow]]{
			Meta: op.Meta{Name: "list_tasks", Path: "/tasks", Level: op.Read, Idempotent: true,
				Summary: "List task center status across research, builds, downloads, and imports",
				Paging:  &op.Paging{Max: 100, Default: 30}},
			Handle: func(ctx context.Context, s *DevServer, in taskListIn) (op.Page[taskCenterRow], error) {
				return s.listCenterTasks(ctx, in)
			},
		}.Bind(s),
		op.Operation[*DevServer, taskIDIn, taskCenterDetail]{
			Meta: op.Meta{Name: "get_center_task", Path: "/task", Level: op.Read, Idempotent: true, NoStore: true, NoMCP: true,
				Summary: "Read the detail of one task center task, including its log tail"},
			Handle: func(ctx context.Context, s *DevServer, in taskIDIn) (taskCenterDetail, error) {
				return s.centerTaskDetail(ctx, in.ID)
			},
		}.Bind(s),
		op.Operation[*DevServer, taskIDIn, taskStatusOut]{
			Meta: op.Meta{Name: "get_task_center_status", Level: op.Read, Idempotent: true,
				Summary: "Read task center status for a task ID, including builds and imports"},
			Handle: func(ctx context.Context, s *DevServer, in taskIDIn) (taskStatusOut, error) {
				return s.mcpCenterTaskStatus(ctx, in.ID)
			},
		}.Bind(s),
		op.Operation[*DevServer, cancelIn, cancelOut]{
			Meta: op.Meta{Name: "cancel_task", Method: "POST", Path: "/cancel_task", Level: op.Run, Exposure: op.ExposeLocal | op.ExposeRemote,
				Summary: "Cancel a running research, download, import or script task"},
			Handle: func(ctx context.Context, s *DevServer, in cancelIn) (cancelOut, error) {
				return s.cancelCenterTask(ctx, in.ID)
			},
		}.Bind(s),
	}
}

func centerRowOf(task *ormu.Task) taskCenterRow {
	stage, _ := mcpTaskLifecycle(task.Status)
	return taskCenterRow{
		ID: task.ID, Mode: task.Mode, Status: task.Status, Stage: stage, Progress: task.Progress, CreateAt: task.CreateAt,
		StartAt: task.StartAt, StopAt: task.StopAt, Strats: tasks.SafeText(task.Strats),
		Periods: tasks.SafeText(task.Periods), Pairs: tasks.SafeText(task.Pairs),
	}
}

func (s *DevServer) listCenterTasks(ctx context.Context, in taskListIn) (op.Page[taskCenterRow], error) {
	before, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return op.Page[taskCenterRow]{}, err
	}
	_, conn, connErr := s.Conn()
	if connErr != nil {
		return op.Page[taskCenterRow]{}, mcpCenterTasksUnavailable()
	}
	defer conn.Close()
	rows, err := conn.QueryContext(ctx, `
		SELECT id, mode, status, progress, create_at, start_at, stop_at, strats, periods, pairs
		FROM task WHERE mode IN `+taskCenterModes+`
			AND (? = '' OR mode = ?) AND (? = 0 OR status = ?)
			AND (? = 0 OR id < ?) ORDER BY id DESC LIMIT ?`,
		in.Mode, in.Mode, in.Status, in.Status, before, before, in.Limit+1)
	if err != nil {
		return op.Page[taskCenterRow]{}, mcpCenterTasksUnavailable()
	}
	defer rows.Close()
	list := make([]taskCenterRow, 0, in.Limit+1)
	for rows.Next() {
		var row taskCenterRow
		if err := rows.Scan(&row.ID, &row.Mode, &row.Status, &row.Progress, &row.CreateAt, &row.StartAt, &row.StopAt,
			&row.Strats, &row.Periods, &row.Pairs); err != nil {
			return op.Page[taskCenterRow]{}, mcpCenterTasksUnavailable()
		}
		row.Strats, row.Periods, row.Pairs = tasks.SafeText(row.Strats), tasks.SafeText(row.Periods), tasks.SafeText(row.Pairs)
		row.Stage, _ = mcpTaskLifecycle(row.Status)
		list = append(list, row)
	}
	if rows.Err() != nil {
		return op.Page[taskCenterRow]{}, mcpCenterTasksUnavailable()
	}
	return op.NewPage(list, in.Limit, func(last taskCenterRow) string { return op.IntCursor(last.ID) }), nil
}

func (s *DevServer) centerTaskDetail(ctx context.Context, id int64) (taskCenterDetail, error) {
	task, err := s.lookupCenterTask(ctx, id)
	if err != nil {
		return taskCenterDetail{}, err
	}
	view := taskCenterDetail{taskCenterRow: centerRowOf(task)}
	switch task.Mode {
	case "backtest", optimizeMode:
		s.taskMu.Lock()
		view.CanCancel = s.canCancelResearchTask(task)
		s.taskMu.Unlock()
		view.Error = tasks.Failure(task)
		view.Log, view.LogPartial = s.researchTaskLog(task)
	case scriptRunMode:
		sv := scriptRunView(task)
		view.Script, view.CanCancel = &sv.Info, s.canCancelScriptRun(task.ID)
		if sv.Info.Error != nil {
			view.Error = sv.Info.Error.Message
		}
	case buildTaskMode:
		view.Build, view.Error, view.Log, view.LogPartial = s.buildTaskDetails(task)
	case mcpDownloadMode, dataImportMode:
		view.Maintenance = s.maintenanceTaskDetails(task)
		view.CanCancel = s.canCancelMaintenanceTask(task.ID)
		if view.Maintenance != nil {
			view.Maintenance.Failure = tasks.SafeText(view.Maintenance.Failure)
			view.Maintenance.Archive = tasks.SafeText(view.Maintenance.Archive)
		}
	}
	return view, nil
}

func (s *DevServer) cancelCenterTask(ctx context.Context, id int64) (cancelOut, error) {
	task, err := s.lookupCenterTask(ctx, id)
	if err != nil {
		return cancelOut{}, err
	}
	switch task.Mode {
	case "backtest", optimizeMode:
		task, err = s.cancelResearchTask(ctx, task.ID, task.Mode)
	case mcpDownloadMode, dataImportMode:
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
