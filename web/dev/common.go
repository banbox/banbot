package dev

import (
	"context"
	"errors"
	"fmt"
	"github.com/banbox/banbot/web/workspace/fail"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"net"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/runcfg"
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

// newScheduler wires the workspace scheduler to this server's database, directories and progress feed.
func (s *DevServer) newScheduler() *sched.Scheduler {
	return sched.New(sched.Deps{Ctx: s.ctx, Wg: &s.wg, Conn: s.Conn, Log: s.logger,
		PrepareConfigs: func(configs map[string]string, paths []string) (string, []string, error) {
			return runcfg.Prepare(s.parsePath, configs, paths)
		}, LoadSpec: s.loadBacktestRunSpec,
		DataDir: s.DataDir, StrategyDir: s.StrategyDir, BacktestDir: s.BacktestDir,
		Progress: s.publishBtProgress, Collect: collectBtTaskResult, Annotate: report.WithBatch, Stamp: wresearch.WithRuntime, Executor: s.btExecutor})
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
func (s *DevServer) taskBaseDir(task *ormu.Task) (string, error) {
	dir, err := s.reports().Layout().BaseDir(task)
	return dir, reportErr(err)
}

func pathWithin(path, parent string) bool     { return tasks.PathWithin(path, parent) }
func hasParentPathComponent(path string) bool { return tasks.HasParentPathComponent(path) }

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
	case errors.Is(fault.Kind, sched.ErrBusy):
		return fiber.NewError(fiber.StatusTooManyRequests, fault.Msg)
	case errors.Is(fault.Kind, sched.ErrUnavailable):
		return fiber.NewError(fiber.StatusServiceUnavailable, fault.Msg)
	default:
		return fiber.NewError(fiber.StatusBadRequest, fault.Msg)
	}
}

// taskReportDirs returns the report directories owned by a task (see report.Layout.ReportDirs).
func (s *DevServer) taskReportDirs(task *ormu.Task) ([]string, error) {
	dirs, err := s.reports().Layout().ReportDirs(task)
	return dirs, reportErr(err)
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
