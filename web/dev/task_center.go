package dev

import (
	"context"
	"database/sql"
	"errors"

	tasks "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/gofiber/fiber/v2"
)

const taskCenterModes = tasks.Modes

const backtestFailureLog = tasks.FailureLog

type taskCenterRow struct {
	ID       int64   `json:"id"`
	Mode     string  `json:"mode"`
	Status   int64   `json:"status"`
	Stage    string  `json:"stage"`
	Progress float64 `json:"progress"`
	CreateAt int64   `json:"createAt"`
	StartAt  int64   `json:"startAt,omitempty"`
	StopAt   int64   `json:"stopAt,omitempty"`
	Strats   string  `json:"strats,omitempty"`
	Periods  string  `json:"periods,omitempty"`
	Pairs    string  `json:"pairs,omitempty"`
}

type taskCenterDetail struct {
	taskCenterRow
	CanCancel   bool                   `json:"canCancel"`
	Error       string                 `json:"error,omitempty"`
	Log         string                 `json:"log,omitempty"`
	LogPartial  bool                   `json:"logPartial,omitempty"`
	Build       *taskCenterBuild       `json:"build,omitempty"`
	Maintenance *taskCenterMaintenance `json:"maintenance,omitempty"`
	Script      *scriptRunInfo         `json:"script,omitempty"`
}

func (s *DevServer) regTaskCenterAPI(api fiber.Router) {
	api.Get("/task_artifact", s.getBuildArtifact)
}

func taskCenterMode(mode string) bool {
	switch mode {
	case mcpDownloadMode, dataImportMode, buildTaskMode, "backtest", optimizeMode, scriptRunMode:
		return true
	}
	return false
}

func (s *DevServer) lookupCenterTask(ctx context.Context, id int64) (*ormu.Task, error) {
	if id <= 0 {
		return nil, fiber.NewError(fiber.StatusBadRequest, "invalid task ID")
	}
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	task, err := qu.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && !taskCenterMode(task.Mode)) {
		return nil, fiber.ErrNotFound
	}
	return task, err
}

func (s *DevServer) researchTaskLog(task *ormu.Task) (string, bool) {
	return tasks.ResearchLog(s.DataDir(), task)
}
