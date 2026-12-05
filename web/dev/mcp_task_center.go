package dev

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
)

const mcpTaskCenterResource = "banbot://tasks/v1/"

type mcpCenterTask struct {
	ID        int64   `json:"id"`
	Mode      string  `json:"mode"`
	Status    int64   `json:"status"`
	Stage     string  `json:"stage"`
	Progress  float64 `json:"progress"`
	CreatedMS int64   `json:"created_at_ms"`
}

type mcpCenterTaskListArgs struct {
	Mode     string `json:"mode,omitempty" jsonschema:"Filter by data_download, data_import, build, backtest, or optimize"`
	Status   int64  `json:"status,omitempty" jsonschema:"Task status code, or zero for all statuses"`
	BeforeID int64  `json:"before_id,omitempty" jsonschema:"Exclusive task ID cursor from source.next_cursor"`
	Limit    int    `json:"limit,omitempty" jsonschema:"Page size from 1 to 100, defaults to 30"`
}

func (s *DevServer) registerMCPTaskCenter(r *mcp.Registry) {
	mcp.Register(r, "list_tasks", "List task center status across research, builds, downloads, and imports", mcp.Read, s.mcpListCenterTasks)
	mcp.Register(r, "get_task_center_status", "Read task center status for a task ID, including builds and imports", mcp.Read,
		func(ctx context.Context, args mcpTaskArgs, source *mcp.Source) (any, error) {
			task, err := s.mcpCenterTaskStatus(ctx, args.TaskID)
			if err == nil {
				source.TaskID = &task.ID
			}
			return task, err
		})
	mcp.RegisterResourceTemplate(r, mcpTaskCenterResource+"{task_id}/status", "Task center status", "application/json", mcp.Read,
		func(ctx context.Context, uri string) (string, error) {
			id, err := mcpReportResourceID(uri, mcpTaskCenterResource, "/status")
			if err != nil {
				return "", mcpCenterTaskNotFound("uri")
			}
			task, err := s.mcpCenterTaskStatus(ctx, id)
			if err != nil {
				return "", err
			}
			data, err := json.Marshal(task)
			return string(data), err
		})
}

func (s *DevServer) mcpListCenterTasks(ctx context.Context, args mcpCenterTaskListArgs, source *mcp.Source) (any, error) {
	switch {
	case args.Mode != "" && !taskCenterMode(args.Mode):
		return nil, mcpError("validation", "mode", "unknown task center mode")
	case args.Status < 0 || args.Status > btStatusInterrupted:
		return nil, mcpError("validation", "status", "unknown task status")
	case args.BeforeID < 0 || args.Limit < 0 || args.Limit > 100:
		return nil, mcpError("validation", "pagination", "expected a nonnegative cursor and a limit from 1 to 100")
	}
	limit := int(pageLimit(int64(args.Limit), 30, 100))
	_, conn, openErr := s.Conn()
	if openErr != nil {
		return nil, mcpCenterTasksUnavailable()
	}
	defer conn.Close()
	rows, err := conn.QueryContext(ctx, `
		SELECT id, mode, status, progress, create_at
		FROM task WHERE mode IN `+taskCenterModes+`
			AND (? = '' OR mode = ?) AND (? = 0 OR status = ?)
			AND (? = 0 OR id < ?) ORDER BY id DESC LIMIT ?`,
		args.Mode, args.Mode, args.Status, args.Status, args.BeforeID, args.BeforeID, limit+1)
	if err != nil {
		return nil, mcpCenterTasksUnavailable()
	}
	defer rows.Close()
	tasks := make([]mcpCenterTask, 0, limit)
	for rows.Next() {
		if len(tasks) == limit {
			source.NextCursor = tasks[limit-1].ID
			break
		}
		var task mcpCenterTask
		if err := rows.Scan(&task.ID, &task.Mode, &task.Status, &task.Progress, &task.CreatedMS); err != nil {
			return nil, mcpCenterTasksUnavailable()
		}
		task.Stage, _ = mcpTaskLifecycle(task.Status)
		tasks = append(tasks, task)
	}
	if rows.Err() != nil {
		return nil, mcpCenterTasksUnavailable()
	}
	return tasks, nil
}

func (s *DevServer) mcpCenterTaskStatus(ctx context.Context, id int64) (mcpCenterTask, error) {
	if id <= 0 {
		return mcpCenterTask{}, mcpError("validation", "task_id", "expected a positive task ID")
	}
	task, err := s.lookupCenterTask(ctx, id)
	if errors.Is(err, fiber.ErrNotFound) {
		return mcpCenterTask{}, mcpCenterTaskNotFound("task_id")
	}
	if err != nil {
		return mcpCenterTask{}, mcpCenterTasksUnavailable()
	}
	stage, _ := mcpTaskLifecycle(task.Status)
	return mcpCenterTask{ID: id, Mode: task.Mode, Status: task.Status, Stage: stage, Progress: task.Progress, CreatedMS: task.CreateAt}, nil
}

func mcpCenterTaskNotFound(field string) error {
	return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: field, Reason: "task center status was not found"}
}

func mcpCenterTasksUnavailable() error {
	return &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "lookup", Reason: "task center storage unavailable"}
}
