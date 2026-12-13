package report

import (
	"errors"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/orm/ormu"
	workspacetask "github.com/banbox/banbot/web/workspace/task"
)

// Errors of the report readers. The web adapters map them to transport statuses.
var (
	// ErrNotFound means the task, report or file does not exist (or is not readable as a report).
	ErrNotFound = errors.New("not found")
	// ErrCancelled means the backtest was cancelled and left no report.
	ErrCancelled = workspacetask.ErrCancelled
	// ErrUnavailable means the read ran out of time.
	ErrUnavailable = errors.New("service unavailable")
)

// ArgError names an invalid argument of a report read.
type ArgError struct{ Field, Message string }

func (e *ArgError) Error() string { return e.Field + ": " + e.Message }

// Layout locates the report files of a workspace: a task path is relative to BacktestDir, a
// configuration snapshot relative to DataDir.
type Layout struct {
	BacktestDir string
	DataDir     string
}

// ResolveRoot resolves a persisted report path below rootDir, rejecting traversal.
func ResolveRoot(rootDir, relPath string) (string, error) {
	return workspacetask.ResolveReportRoot(rootDir, relPath)
}

// BaseDir resolves a task path below the backtest root.
func (l Layout) BaseDir(task *ormu.Task) (string, error) {
	return workspacetask.BaseDir(l.BacktestDir, task)
}

// ReportDirs returns the report directories owned by a task (a cancelled task yields ErrCancelled).
func (l Layout) ReportDirs(task *ormu.Task) ([]string, error) {
	return workspacetask.ReportDirs(l.BacktestDir, task)
}

// FirstDir picks the first directory holding marker, or the first directory when none does.
func FirstDir(dirs []string, marker string) string { return workspacetask.FirstReportDir(dirs, marker) }

// FilePath resolves a report-relative file path, rejecting anything outside reportDir.
func FilePath(reportDir, rawPath string) (string, error) {
	return workspacetask.ReportFilePath(reportDir, rawPath)
}

// OpenReportFile opens a regular file below the data directory without following links.
func (l Layout) OpenReportFile(path string) (*os.File, error) {
	baseDir, err := filepath.Abs(l.DataDir)
	if err != nil {
		return nil, err
	}
	rel, err := filepath.Rel(baseDir, path)
	if err != nil {
		return nil, err
	}
	return OpenWorkspaceFile(baseDir, rel)
}

// OpenBacktestRoot opens the backtest directory as a root; a missing directory is (nil, nil).
func (l Layout) OpenBacktestRoot() (*os.Root, string, error) {
	rootDir, err := filepath.Abs(l.BacktestDir)
	if err != nil {
		return nil, "", err
	}
	root, err := os.OpenRoot(rootDir)
	if os.IsNotExist(err) {
		return nil, rootDir, nil
	}
	return root, rootDir, err
}

// notFound is an ErrNotFound with its own message.
type notFound string

func (e notFound) Error() string        { return string(e) }
func (e notFound) Is(target error) bool { return target == ErrNotFound }
