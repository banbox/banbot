package common

import (
	"context"
	"database/sql"
	"errors"

	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/gofiber/fiber/v2"
)

const TaskCenterModes = tasks.Modes

const BacktestFailureLog = tasks.FailureLog

func TaskCenterMode(mode string) bool { return tasks.CenterMode(mode) }

func (s *Core) LookupCenterTask(ctx context.Context, id int64) (*ormu.Task, error) {
	if id <= 0 {
		return nil, fiber.NewError(fiber.StatusBadRequest, "invalid task ID")
	}
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	task, err := qu.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && !TaskCenterMode(task.Mode)) {
		return nil, fiber.ErrNotFound
	}
	return task, err
}

// CancelOut is the outcome of cancelling a task.
type CancelOut struct {
	ID       int64  `json:"id"`
	Status   int64  `json:"status"`
	Stage    string `json:"stage"`
	Terminal bool   `json:"terminal"`
}

// RefTaskID names the cancelled task for the MCP source block.
func (c CancelOut) RefTaskID() int64 { return c.ID }
