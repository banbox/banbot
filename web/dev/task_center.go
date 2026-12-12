package dev

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	tasks "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/gofiber/fiber/v2"
)

const taskCenterModes = tasks.Modes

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

func (s *DevServer) openResearchTaskRoot(task *ormu.Task) (*os.Root, error) {
	path := task.Path
	switch task.Mode {
	case optimizeMode:
		if !optimizeTaskPath.MatchString(path) {
			return nil, os.ErrInvalid
		}
	case "backtest":
		if !filepath.IsLocal(path) || hasParentPathComponent(path) || filepath.Clean(path) == "." {
			return nil, os.ErrInvalid
		}
	default:
		return nil, os.ErrInvalid
	}
	// Open the configured workspace first, then the task directory inside it.
	workspace, err := os.OpenRoot(s.DataDir())
	if err != nil {
		return nil, err
	}
	defer workspace.Close()
	tasks, err := workspace.OpenRoot(task.Mode)
	if err != nil {
		return nil, err
	}
	defer tasks.Close()
	info, err := tasks.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, os.ErrInvalid
	}
	return tasks.OpenRoot(path)
}

const backtestFailureLog = "command-error.log"

func (s *DevServer) recordBacktestFailureLog(task *ormu.Task, output string) {
	log, _ := tasks.LogTail(output, false)
	if log == "" {
		return
	}
	root, err := s.openResearchTaskRoot(task)
	if err != nil {
		return
	}
	defer root.Close()
	f, err := root.OpenFile(backtestFailureLog, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err == nil {
		defer f.Close()
		_, _ = io.WriteString(f, log)
	}
}

func (s *DevServer) researchTaskLog(task *ormu.Task) (string, bool) {
	root, err := s.openResearchTaskRoot(task)
	if err != nil {
		return "", false
	}
	defer root.Close()

	candidates := []string{"command.log"}
	if task.Mode == "backtest" {
		candidates = nil
		if task.Status == ormu.BtStatusFail {
			candidates = append(candidates, backtestFailureLog)
		}
		candidates = append(candidates, "out.log")
		var info struct {
			ReportPaths []string `json:"reportPaths"`
		}
		if json.Unmarshal([]byte(task.Info), &info) == nil {
			for _, child := range info.ReportPaths {
				local, err := filepath.Rel(task.Path, child)
				if err == nil && filepath.IsLocal(local) {
					candidates = append(candidates, filepath.Join(local, "out.log"))
				} else if filepath.IsLocal(child) && !hasParentPathComponent(child) {
					candidates = append(candidates, filepath.Join(child, "out.log"))
				}
			}
		}
		if task.Status != ormu.BtStatusFail {
			candidates = append(candidates, backtestFailureLog)
		}
	}
	for _, name := range candidates {
		if log, partial := tasks.ReadLog(root, name); log != "" {
			return log, partial
		}
	}
	return "", false
}
