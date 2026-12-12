package dev

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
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

func validateWebAuth(host, password string) error {
	ip := net.ParseIP(strings.Trim(host, "[]"))
	if password == "" && !strings.EqualFold(host, "localhost") && !ip.IsLoopback() {
		return fmt.Errorf("web password is required when binding to %s", host)
	}
	return nil
}

func (s *DevServer) getGobOrders(path string) ([]*ormo.InOutOrder, *errs.Error) {
	s.ordersMu.Lock()
	defer s.ordersMu.Unlock()
	if s.cachePath == path {
		return append([]*ormo.InOutOrder(nil), s.cacheOrders...), nil
	}
	orders, err := ormo.LoadOrdersGob(path)
	if err != nil {
		return nil, err
	}
	s.cacheOrders = orders
	s.cachePath = path
	return append([]*ormo.InOutOrder(nil), s.cacheOrders...), nil
}

// newScheduler wires the workspace scheduler to this server's database, directories and progress feed.
func (s *DevServer) newScheduler() *sched.Scheduler {
	return sched.New(sched.Deps{Ctx: s.ctx, Wg: &s.wg, Conn: s.Conn, Log: s.logger,
		DataDir: s.DataDir, StrategyDir: s.StrategyDir, BacktestDir: s.BacktestDir,
		Progress: s.publishBtProgress, Collect: collectBtTaskResult, Annotate: withBtBatch, Stamp: withResearchRuntime})
}

// collectBtResults registers report directories without a task row and drops rows whose report vanished.
func (s *DevServer) collectBtResults() error {
	qu, conn, err := s.Conn()
	if err != nil {
		return err
	}
	defer conn.Close()
	return tasks.CollectResults(context.Background(), qu, s.BacktestDir(), collectBtTaskResult, s.logger())
}

// collectBtTaskResult reads a unified, regular or --separate report of a task directory. Separate
// backtests keep the task root as a metadata directory with one complete report per policy_N child;
// the parent is published only after every configured policy has produced a report.
func collectBtTaskResult(rootDir, relPath string) (*ormu.Task, error) {
	if unified, err := collectUnifiedBtTask(rootDir, relPath); err != nil || unified != nil {
		return unified, err
	}
	task, err := tasks.CollectTask(rootDir, relPath)
	if err != nil || task != nil {
		return task, err
	}
	return tasks.CollectSeparate(rootDir, relPath)
}

func (s *DevServer) taskBaseDir(task *ormu.Task) (string, error) {
	return tasks.BaseDir(s.BacktestDir(), task)
}

// taskReportDirs lists the report directories of a backtest; a cancelled backtest answers 409.
func (s *DevServer) taskReportDirs(task *ormu.Task) ([]string, error) {
	dirs, err := tasks.ReportDirs(s.BacktestDir(), task)
	if errors.Is(err, tasks.ErrCancelled) {
		return nil, fiber.NewError(fiber.StatusConflict, err.Error())
	}
	return dirs, err
}

func resolveReportRoot(rootDir, relPath string) (string, error) {
	return tasks.ResolveReportRoot(rootDir, relPath)
}
func pathWithin(path, parent string) bool            { return tasks.PathWithin(path, parent) }
func hasParentPathComponent(path string) bool        { return tasks.HasParentPathComponent(path) }
func firstReportDir(dirs []string, m string) string  { return tasks.FirstReportDir(dirs, m) }
func reportFilePath(dir, raw string) (string, error) { return tasks.ReportFilePath(dir, raw) }

// faultError maps a workspace Fault kind to the HTTP status handlers reply with.
func faultError(err error) error {
	var fault *sched.Fault
	if !errors.As(err, &fault) {
		return err
	}
	switch {
	case errors.Is(fault.Kind, sched.ErrNotFound):
		return fiber.NewError(fiber.StatusNotFound, fault.Msg)
	case errors.Is(fault.Kind, sched.ErrConflict):
		return fiber.NewError(fiber.StatusConflict, fault.Msg)
	default:
		return fiber.NewError(fiber.StatusBadRequest, fault.Msg)
	}
}

func (s *DevServer) MergeConfig(inText string, skips ...string) (string, error) {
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
	paths = append(paths, s.configPaths...)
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
func statusToolError(status int, msg string) *mcp.ToolError {
	te := &mcp.ToolError{Stage: "request", Reason: boundedDiagnostic(msg)}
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
