package common

import (
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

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
