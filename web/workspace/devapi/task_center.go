package devapi

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/gofiber/fiber/v2"
)

// TaskCenterResource is the URI base of the task center status resources.
const TaskCenterResource = "banbot://tasks/v1/"

// CenterTaskNotFound is the tool error of a missing task center status.
func CenterTaskNotFound(field string) error {
	return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: field, Reason: "task center status was not found"}
}

// CenterUnavailable is the tool error of an unreadable task center storage.
func CenterUnavailable() error {
	return &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "lookup", Reason: "task center storage unavailable"}
}

// CenterStatus reads the task center status of one task through lookup, which answers fiber.ErrNotFound for
// tasks outside the task center.
func CenterStatus(ctx context.Context, lookup func(context.Context, int64) (*ormu.Task, error), id int64) (tasks.StatusOut, error) {
	if id <= 0 {
		return tasks.StatusOut{}, McpError("validation", "task_id", "expected a positive task ID")
	}
	task, err := lookup(ctx, id)
	if errors.Is(err, fiber.ErrNotFound) {
		return tasks.StatusOut{}, CenterTaskNotFound("task_id")
	}
	if err != nil {
		return tasks.StatusOut{}, CenterUnavailable()
	}
	return tasks.StatusOf(task), nil
}

// RegisterCenterResource serves the task center status as a resource template.
func RegisterCenterResource(r *mcp.Registry, lookup func(context.Context, int64) (*ormu.Task, error)) {
	mcp.RegisterResourceTemplate(r, TaskCenterResource+"{task_id}/status", "Task center status", "application/json", mcp.Read,
		func(ctx context.Context, uri string) (string, error) {
			id, err := McpReportResourceID(uri, TaskCenterResource, "/status")
			if err != nil {
				return "", CenterTaskNotFound("uri")
			}
			status, err := CenterStatus(ctx, lookup, id)
			if err != nil {
				return "", err
			}
			data, err := json.Marshal(status)
			return string(data), err
		})
}
