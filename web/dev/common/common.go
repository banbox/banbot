package common

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"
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

// CollectBtTaskResult reads a unified, regular or --separate report of a task directory. Separate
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

// TaskBaseDir resolves a task path below the configured backtest root.
func (s *Core) TaskBaseDir(task *ormu.Task) (string, error) {
	dir, err := s.Reports().Layout().BaseDir(task)
	return dir, devapi.ReportErr(err)
}

// TaskReportDirs returns the report directories owned by a task (see report.Layout.ReportDirs).
func (s *Core) TaskReportDirs(task *ormu.Task) ([]string, error) {
	dirs, err := s.Reports().Layout().ReportDirs(task)
	return dirs, devapi.ReportErr(err)
}
