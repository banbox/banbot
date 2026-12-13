package artifact

import (
	"os"
	"strconv"

	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

// ResourceBases are the URI prefixes under which the report resources of backtests and optimizations are served.
type ResourceBases struct{ Backtest, Optimize string }

// Resources lists the resource URIs a task offers: the optimization trials once the results directory
// exists (optimizeReady), or the configuration and summary of a backtest that left them.
func (s *Store) Resources(task *ormu.Task, bases ResourceBases, optimizeReady func(*ormu.Task) bool) []string {
	artifacts := make([]string, 0, 2)
	switch {
	case task.Mode == tasks.ModeOptimize:
		if optimizeReady(task) {
			artifacts = append(artifacts, bases.Optimize+strconv.FormatInt(task.ID, 10)+"/trials")
		}
		return artifacts
	case task.Mode != tasks.ModeBacktest:
		return artifacts
	}
	uri := bases.Backtest + strconv.FormatInt(task.ID, 10)
	if task.Config != "" && len(task.Config) <= ConfigLimit {
		artifacts = append(artifacts, uri+"/config")
	}
	root, base, err := s.OpenTask(task)
	if err != nil {
		return artifacts
	}
	defer root.Close()
	if task.Config == "" && hasFile(root, ".", "config.yml", ConfigLimit) {
		artifacts = append(artifacts, uri+"/config")
	}
	dirs, dirErr := s.ResultDirs(task, base)
	if dirErr == nil && task.Config == "" && len(artifacts) == 0 {
		for _, dir := range dirs {
			if hasFile(root, dir, "config.yml", ConfigLimit) {
				artifacts = append(artifacts, uri+"/config")
				break
			}
		}
	}
	if Ready(task, true) == nil {
		if hasFile(root, ".", "run.json", JSONLimit) || hasFile(root, "run", "run.json", JSONLimit) ||
			dirErr == nil && len(dirs) > 0 && hasFile(root, dirs[0], "detail.json", JSONLimit) {
			return append(artifacts, uri+"/summary")
		}
	}
	return artifacts
}

func hasFile(root *os.Root, dir, name string, maxBytes int64) bool {
	if dir != "." {
		sub, err := OpenDir(root, dir)
		if err != nil {
			return false
		}
		defer sub.Close()
		root = sub
	}
	info, err := root.Lstat(name)
	return err == nil && info.Mode().IsRegular() && info.Size() <= maxBytes
}

// SummaryReady checks that a backtest finished with a report: a run still in progress is retryable,
// any other unfinished task has no summary.
func SummaryReady(task *ormu.Task) error {
	if task.Status == ormu.BtStatusDone {
		return nil
	}
	if stage, terminal := tasks.Lifecycle(task.Status); !terminal && stage != "unknown" {
		return &Error{Kind: InProgress, Stage: "report", Field: "task_id", Reason: "the backtest is still in progress"}
	}
	return &Error{Kind: NotFound, Stage: "report", Field: "task_id", Reason: "the backtest has no completed report"}
}
