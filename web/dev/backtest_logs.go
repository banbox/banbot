package dev

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/banbox/banbot/orm/ormu"
)

func (s *DevServer) openBacktestLog(task *ormu.Task, preferFailure bool) (*os.File, error) {
	dirs, err := s.taskReportDirs(task)
	if err != nil {
		return nil, err
	}
	taskDir, err := s.taskBaseDir(task)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(dirs, taskDir) {
		dirs = append(dirs, taskDir)
	}
	rootDir, err := filepath.Abs(s.BacktestDir())
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(rootDir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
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
		candidates = append(candidates, filepath.Join(taskDir, backtestFailureLog))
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
		if path == backtestFailureLog && info.Size() == 0 {
			continue
		}
		return taskRoot.Open(path)
	}
	return nil, nil
}
