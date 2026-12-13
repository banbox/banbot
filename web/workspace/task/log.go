package task

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"regexp"

	"github.com/banbox/banbot/orm/ormu"
)

// FailureLog is the file a failed backtest command's output is stored in, inside the task directory.
const FailureLog = "command-error.log"

var optimizePath = regexp.MustCompile(`^(run|key)-[a-z0-9]+$`)

// ValidOptimizePath reports whether path names an optimization task directory.
func ValidOptimizePath(path string) bool { return optimizePath.MatchString(path) }

// OpenResearchRoot opens the directory of a backtest or optimization task below dataDir. The
// configured workspace is opened first, then the task directory inside it, so a symlink or a
// traversal in the stored path cannot leave the workspace.
func OpenResearchRoot(dataDir string, task *ormu.Task) (*os.Root, error) {
	path := task.Path
	switch task.Mode {
	case ModeOptimize:
		if !ValidOptimizePath(path) {
			return nil, os.ErrInvalid
		}
	case ModeBacktest:
		if !filepath.IsLocal(path) || HasParentPathComponent(path) || filepath.Clean(path) == "." {
			return nil, os.ErrInvalid
		}
	default:
		return nil, os.ErrInvalid
	}
	workspace, err := os.OpenRoot(dataDir)
	if err != nil {
		return nil, err
	}
	defer workspace.Close()
	tasks, err := workspace.OpenRoot(task.Mode)
	if err != nil {
		return nil, err
	}
	defer tasks.Close()
	info, err := tasks.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, os.ErrInvalid
	}
	return tasks.OpenRoot(path)
}

// RecordFailureLog stores the redacted tail of a failed backtest command's output in the task directory.
func RecordFailureLog(dataDir string, task *ormu.Task, output string) {
	log, _ := LogTail(output, false)
	if log == "" {
		return
	}
	root, err := OpenResearchRoot(dataDir, task)
	if err != nil {
		return
	}
	defer root.Close()
	f, err := root.OpenFile(FailureLog, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err == nil {
		defer f.Close()
		_, _ = io.WriteString(f, log)
	}
}

// ResearchLog reads the redacted log tail of a backtest or optimization task.
func ResearchLog(dataDir string, task *ormu.Task) (string, bool) {
	root, err := OpenResearchRoot(dataDir, task)
	if err != nil {
		return "", false
	}
	defer root.Close()

	candidates := []string{"command.log"}
	if task.Mode == ModeBacktest {
		candidates = nil
		if task.Status == ormu.BtStatusFail {
			candidates = append(candidates, FailureLog)
		}
		candidates = append(candidates, "out.log")
		var info struct {
			ReportPaths []string `json:"reportPaths"`
		}
		if json.Unmarshal([]byte(task.Info), &info) == nil {
			for _, child := range info.ReportPaths {
				local, err := filepath.Rel(task.Path, child)
				if err == nil && filepath.IsLocal(local) {
					candidates = append(candidates, filepath.Join(local, "out.log"))
				} else if filepath.IsLocal(child) && !HasParentPathComponent(child) {
					candidates = append(candidates, filepath.Join(child, "out.log"))
				}
			}
		}
		if task.Status != ormu.BtStatusFail {
			candidates = append(candidates, FailureLog)
		}
	}
	for _, name := range candidates {
		if log, partial := ReadLog(root, name); log != "" {
			return log, partial
		}
	}
	return "", false
}
