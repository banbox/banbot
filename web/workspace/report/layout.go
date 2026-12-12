package report

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/orm/ormu"
	workspacetask "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banexg/utils"
)

// Errors of the report readers. The web adapters map them to transport statuses.
var (
	// ErrNotFound means the task, report or file does not exist (or is not readable as a report).
	ErrNotFound = errors.New("not found")
	// ErrCancelled means the backtest was cancelled and left no report.
	ErrCancelled = errors.New("backtest was cancelled")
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

// PathWithin reports whether path is parent or lies below it.
func PathWithin(path, parent string) bool {
	rel, err := filepath.Rel(parent, path)
	if err != nil || rel == "." || rel == ".." {
		return err == nil && rel == "."
	}
	return !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

// ResolveRoot resolves a persisted report path below rootDir. Report discovery normally supplies
// paths produced by filepath.Walk, but callers can also pass database values; traversal is rejected
// before touching the filesystem so a malformed task cannot turn collection into an arbitrary read.
func ResolveRoot(rootDir, relPath string) (string, error) {
	root, err := filepath.Abs(rootDir)
	if err != nil {
		return "", err
	}
	path := filepath.FromSlash(strings.TrimSpace(relPath))
	if !filepath.IsLocal(path) {
		return "", fmt.Errorf("report path must be relative: %q", relPath)
	}
	resolved, err := filepath.Abs(filepath.Join(root, path))
	if err != nil {
		return "", err
	}
	if !PathWithin(resolved, root) || resolved == root {
		return "", fmt.Errorf("report path escapes output root: %q", relPath)
	}
	return resolved, nil
}

// BaseDir resolves a task path below the backtest root. Task paths are persisted by the server, but
// validating the boundary keeps a malformed row from turning the report APIs into file readers.
func (l Layout) BaseDir(task *ormu.Task) (string, error) {
	if task == nil {
		return "", fmt.Errorf("backtest task is required")
	}
	rawPath := strings.TrimSpace(task.Path)
	if rawPath == "" {
		return "", fmt.Errorf("backtest task path is empty")
	}
	path := filepath.FromSlash(rawPath)
	if filepath.IsAbs(path) {
		return "", fmt.Errorf("backtest task path must be relative: %q", task.Path)
	}
	root, err := filepath.Abs(l.BacktestDir)
	if err != nil {
		return "", err
	}
	base, err := filepath.Abs(filepath.Join(root, path))
	if err != nil {
		return "", err
	}
	if !PathWithin(base, root) || base == root {
		return "", fmt.Errorf("backtest task path escapes output root: %q", task.Path)
	}
	return base, nil
}

// ReportDirs returns the report directories owned by a task. A regular task has one directory. A
// completed --separate task records child reports in Info.reportPaths; only paths below the task
// directory are accepted. The order is stable so handlers consistently pick policy_1 as the summary view.
func (l Layout) ReportDirs(task *ormu.Task) ([]string, error) {
	if task != nil && task.Status == workspacetask.StatusCancelled {
		return nil, ErrCancelled
	}
	base, err := l.BaseDir(task)
	if err != nil {
		return nil, err
	}
	dirs := []string{base}
	if strings.TrimSpace(task.Info) == "" {
		return dirs, nil
	}
	var info struct {
		Separate    bool     `json:"separate"`
		Unified     bool     `json:"unified"`
		ReportPaths []string `json:"reportPaths"`
	}
	if err := utils.Unmarshal([]byte(task.Info), &info, utils.JsonNumDefault); err != nil {
		// Info predates separate reports for older tasks. Keep the regular path
		// behavior when an unrelated legacy payload is malformed.
		return dirs, nil
	}
	if (!info.Separate && !info.Unified) || len(info.ReportPaths) == 0 {
		return dirs, nil
	}
	resolved := make([]string, 0, len(info.ReportPaths))
	for _, rawPath := range info.ReportPaths {
		relPath := filepath.FromSlash(strings.TrimSpace(rawPath))
		if relPath == "" || filepath.IsAbs(relPath) {
			return nil, fmt.Errorf("invalid separate report path: %q", rawPath)
		}
		rooted, err := filepath.Abs(filepath.Join(l.BacktestDir, relPath))
		if err != nil {
			return nil, err
		}
		if !PathWithin(rooted, base) {
			// Older callers may store paths relative to the task directory
			// ("policy_1") instead of relative to the backtest root
			// ("task/policy_1"). Accept that form only after the same boundary
			// check; traversal remains rejected.
			if hasParentComponent(relPath) {
				return nil, fmt.Errorf("separate report path escapes task directory: %q", rawPath)
			}
			rooted, err = filepath.Abs(filepath.Join(base, relPath))
			if err != nil || !PathWithin(rooted, base) {
				return nil, fmt.Errorf("separate report path escapes task directory: %q", rawPath)
			}
		}
		resolved = append(resolved, rooted)
	}
	if info.Unified {
		return append(resolved, base), nil
	}
	return resolved, nil
}

// FirstDir picks the first directory holding marker, or the first directory when none does.
func FirstDir(dirs []string, marker string) string {
	if len(dirs) == 0 {
		return ""
	}
	if marker == "" {
		return dirs[0]
	}
	for _, dir := range dirs {
		if _, err := os.Stat(filepath.Join(dir, marker)); err == nil {
			return dir
		}
	}
	return dirs[0]
}

// FilePath resolves a report-relative file path, rejecting anything outside reportDir.
func FilePath(reportDir, rawPath string) (string, error) {
	relPath := filepath.FromSlash(strings.TrimSpace(rawPath))
	if relPath == "" || filepath.IsAbs(relPath) {
		return "", fmt.Errorf("report file path must be relative: %q", rawPath)
	}
	path, err := filepath.Abs(filepath.Join(reportDir, relPath))
	if err != nil {
		return "", err
	}
	if !PathWithin(path, reportDir) {
		return "", fmt.Errorf("report file path escapes report directory: %q", rawPath)
	}
	return path, nil
}

func hasParentComponent(path string) bool {
	for _, part := range strings.FieldsFunc(path, func(r rune) bool { return r == '/' || r == '\\' }) {
		if part == ".." {
			return true
		}
	}
	return false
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
