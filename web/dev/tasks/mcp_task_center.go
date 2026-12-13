package tasks

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/web/mcp"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/gofiber/fiber/v2"
)

const mcpTaskCenterResource = "banbot://tasks/v1/"

func (s *Handlers) RegisterMCPTaskCenter(r *mcp.Registry) {
	mcp.RegisterResourceTemplate(r, mcpTaskCenterResource+"{task_id}/status", "Task center status", "application/json", mcp.Read,
		func(ctx context.Context, uri string) (string, error) {
			id, err := devapi.McpReportResourceID(uri, mcpTaskCenterResource, "/status")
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

func (s *Handlers) mcpCenterTaskStatus(ctx context.Context, id int64) (taskStatusOut, error) {
	if id <= 0 {
		return taskStatusOut{}, devapi.McpError("validation", "task_id", "expected a positive task ID")
	}
	task, err := s.LookupCenterTask(ctx, id)
	if errors.Is(err, fiber.ErrNotFound) {
		return taskStatusOut{}, mcpCenterTaskNotFound("task_id")
	}
	if err != nil {
		return taskStatusOut{}, mcpCenterTasksUnavailable()
	}
	return tasks.StatusOf(task), nil
}

func mcpCenterTaskNotFound(field string) error {
	return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: field, Reason: "task center status was not found"}
}

func mcpCenterTasksUnavailable() error {
	return &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "lookup", Reason: "task center storage unavailable"}
}
