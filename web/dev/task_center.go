package dev

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/gofiber/fiber/v2"
)

const taskCenterModes = "('data_download','data_import','build','backtest','optimize','script_run')"
const taskLogLimit = 32 << 10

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

func taskFailure(task *ormu.Task) string {
	if task.Status != ormu.BtStatusFail {
		return ""
	}
	var info struct {
		Info string `json:"info"`
		Run  struct {
			Errors []string `json:"errors"`
		} `json:"run"`
	}
	if json.Unmarshal([]byte(task.Info), &info) == nil {
		return safeTaskText(strings.TrimSpace(strings.Join(append([]string{info.Info}, info.Run.Errors...), "\n")))
	}
	return safeTaskText(task.Info)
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
	log, _ := taskLogTail(output, false)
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
		if log, partial := readCenterLog(root, name); log != "" {
			return log, partial
		}
	}
	return "", false
}

func readCenterLog(root *os.Root, name string) (string, bool) {
	// Stat first to skip pipes and devices in old or manually imported reports.
	info, err := root.Stat(name)
	if err != nil || !info.Mode().IsRegular() {
		return "", false
	}
	file, err := root.Open(name)
	if err != nil {
		return "", false
	}
	defer file.Close()
	size := info.Size()
	data, err := io.ReadAll(io.NewSectionReader(file, max(0, size-taskLogLimit), min(size, taskLogLimit)))
	if err != nil {
		return "", false
	}
	return taskLogTail(string(data), size > taskLogLimit)
}

func taskLogTail(raw string, partial bool) (string, bool) {
	if len(raw) > taskLogLimit {
		raw, partial = raw[len(raw)-taskLogLimit:], true
	}
	if partial {
		// The first line might start inside a credential value.
		_, raw, _ = strings.Cut(raw, "\n")
	}
	return safeTaskText(raw), partial
}

var taskURLCredentials = regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://)[^\s/@]+@`)
var taskCredentialField = regexp.MustCompile(`(?i)([\w-]*(?:password|passwd|pwd|passphrase|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|signature|authorization)[\w-]*["']?\s*[:=]\s*)(?:"[^"\n]*"|'[^'\n]*'|(?:basic|bearer)\s+[^\s,;}]+|[^\s,;&}]+)`)

func safeTaskText(text string) string {
	text = taskURLCredentials.ReplaceAllString(text, "${1}[redacted]@")
	return taskCredentialField.ReplaceAllString(text, "${1}[redacted]")
}
