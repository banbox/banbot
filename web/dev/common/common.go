package common

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

type CmdArgs struct {
	Port           int
	Host           string
	Configs        config.ArrString
	ConfigData     string
	DataDir        string
	StrategyDir    string
	LogLevel       string
	LogFile        string
	TimeZone       string
	Password       string
	MCP            bool
	MCPOptional    bool // MCP enabled only by default: a listen failure is not fatal
	MCPWrite       bool
	MCPPort        int
	FactorResearch bool
	OpenBrowser    bool // open the Web UI in the default browser once the listener is up
}

func ValidateWebAuth(host, password string) error {
	ip := net.ParseIP(strings.Trim(host, "[]"))
	if password == "" && !strings.EqualFold(host, "localhost") && !ip.IsLoopback() {
		return fmt.Errorf("web password is required when binding to %s", host)
	}
	return nil
}

// collectBtTaskResult reads a unified, regular or --separate report of a task directory. Separate
// backtests keep the task root as a metadata directory with one complete report per policy_N child;
// the parent is published only after every configured policy has produced a report.
func CollectBtTaskResult(rootDir, relPath string) (*ormu.Task, error) {
	if unified, err := report.CollectUnifiedTask(rootDir, relPath); err != nil || unified != nil {
		return unified, err
	}
	task, err := tasks.CollectTask(rootDir, relPath)
	if err != nil || task != nil {
		return task, err
	}
	return tasks.CollectSeparate(rootDir, relPath)
}

// taskBaseDir resolves a task path below the configured backtest root.
func (s *Core) TaskBaseDir(task *ormu.Task) (string, error) {
	dir, err := s.Reports().Layout().BaseDir(task)
	return dir, ReportErr(err)
}

func PathWithin(path, parent string) bool { return tasks.PathWithin(path, parent) }

func HasParentPathComponent(path string) bool { return tasks.HasParentPathComponent(path) }

// faultError maps a workspace Fault kind to the HTTP status handlers reply with.
func FaultError(err error) error {
	var fault *sched.Fault
	if !errors.As(err, &fault) {
		return err
	}
	switch {
	case errors.Is(fault.Kind, sched.ErrNotFound):
		return fiber.NewError(fiber.StatusNotFound, fault.Msg)
	case errors.Is(fault.Kind, sched.ErrConflict):
		return fiber.NewError(fiber.StatusConflict, fault.Msg)
	case errors.Is(fault.Kind, sched.ErrBusy):
		return fiber.NewError(fiber.StatusTooManyRequests, fault.Msg)
	case errors.Is(fault.Kind, sched.ErrUnavailable):
		return fiber.NewError(fiber.StatusServiceUnavailable, fault.Msg)
	default:
		return fiber.NewError(fiber.StatusBadRequest, fault.Msg)
	}
}

// taskReportDirs returns the report directories owned by a task (see report.Layout.ReportDirs).
func (s *Core) TaskReportDirs(task *ormu.Task) ([]string, error) {
	dirs, err := s.Reports().Layout().ReportDirs(task)
	return dirs, ReportErr(err)
}

func (s *Core) MergeConfig(inText string, skips ...string) (string, error) {
	dataDir := s.DataDir()
	if dataDir == "" {
		return "", errs.NewMsg(errs.CodeParamRequired, "-datadir is empty")
	}
	tryNames := []string{"config.yml", "config.local.yml"}
	var paths []string
	for _, name := range tryNames {
		path := filepath.Join(dataDir, name)
		if _, err := os.Stat(path); err == nil {
			paths = append(paths, path)
		}
	}
	paths = append(paths, s.ConfigPaths...)
	if inText != "" {
		tmp, err := os.CreateTemp(os.TempDir(), "tmp_cfg")
		if err != nil {
			return "", err
		}
		defer os.Remove(tmp.Name())
		tmp.WriteString(inText)
		paths = append(paths, tmp.Name())
	}
	return config.MergeConfigPaths(paths, skips...)
}

// statusToolError maps the HTTP status a REST handler would have set to the
// tool error code MCP callers see; the message is bounded to one line.
func StatusToolError(status int, msg string) *mcp.ToolError {
	te := &mcp.ToolError{Stage: "request", Reason: fail.Bounded(msg)}
	if te.Reason == "" {
		te.Reason = fmt.Sprintf("request failed (%d)", status)
	}
	switch status {
	case 400, 422:
		te.Code, te.Stage = mcp.CodeInvalidArgument, "validation"
	case 401, 403:
		te.Code, te.Stage = mcp.CodeForbidden, "authorization"
	case 404:
		te.Code, te.Stage = mcp.CodeNotFound, "lookup"
	case 409:
		te.Code, te.Stage = mcp.CodeConflict, "conflict"
	case 429:
		te.Code, te.Stage, te.Retryable, te.RetryAfterMS = mcp.CodeRateLimited, "rate_limit", true, 1000
	default:
		te.Code = mcp.CodeUnavailable
	}
	return te
}
