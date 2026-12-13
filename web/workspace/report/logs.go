package report

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/banbox/banbot/orm/ormu"
)

// OpenLog opens the log of a backtest task: the report's out.log, or for a failed task (and when
// preferFailure is set) the non-empty failureLog the runner wrote beside the task. A task without
// a log yields (nil, nil).
func (l Layout) OpenLog(task *ormu.Task, preferFailure bool, failureLog string) (*os.File, error) {
	dirs, err := l.ReportDirs(task)
	if err != nil {
		return nil, err
	}
	taskDir, err := l.BaseDir(task)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(dirs, taskDir) {
		dirs = append(dirs, taskDir)
	}
	root, rootDir, err := l.OpenBacktestRoot()
	if err != nil || root == nil {
		return nil, err
	}
	defer root.Close()
	taskPath, err := filepath.Rel(rootDir, taskDir)
	if err != nil {
		return nil, err
	}
	info, err := root.Lstat(taskPath)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("backtest task path is not a directory")
	}
	taskRoot, err := root.OpenRoot(taskPath)
	if err != nil {
		return nil, err
	}
	defer taskRoot.Close()
	var candidates []string
	if preferFailure && task.Status == ormu.BtStatusFail {
		candidates = append(candidates, filepath.Join(taskDir, failureLog))
	}
	for _, dir := range dirs {
		candidates = append(candidates, filepath.Join(dir, "out.log"))
	}
	for _, candidate := range candidates {
		path, err := filepath.Rel(taskDir, candidate)
		if err != nil {
			return nil, err
		}
		info, err := taskRoot.Stat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("backtest log is not a regular file")
		}
		if path == failureLog && info.Size() == 0 {
			continue
		}
		return taskRoot.Open(path)
	}
	return nil, nil
}
