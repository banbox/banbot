package editor

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/pkg/fsx"
	workspacetask "github.com/banbox/banbot/web/workspace/task"
)

// PathError is a path that SourcePath refuses; Reason is safe to show the caller.
type PathError struct{ Reason string }

func (e *PathError) Error() string { return e.Reason }

var errOutside = &PathError{Reason: "expected a path inside the strategy project"}

// SourcePath confines path to the strategy project and returns it relative to the project root, with
// every symbolic link resolved. Aliases ($, @), absolute paths and parent components are refused.
// With source set the path must be an existing regular Go file; otherwise it may be a not yet
// existing output file whose directory exists. It is the strict form the MCP tools use; ParsePath is
// the editor's, which also accepts the data directory aliases.
func (p *Project) SourcePath(path string, source bool) (string, error) {
	if path == "" || filepath.IsAbs(path) || strings.HasPrefix(path, "@") ||
		strings.HasPrefix(path, "$") || workspacetask.HasParentPathComponent(path) {
		return "", errOutside
	}
	if source && filepath.Ext(path) != ".go" {
		return "", &PathError{Reason: "expected a Go source file"}
	}
	root, err := p.RootDir()
	if err != nil {
		return "", errOutside
	}
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return "", errOutside
	}
	resolved, err := p.ParsePath(path)
	if err != nil {
		return "", errOutside
	}
	realPath, err := filepath.EvalSymlinks(resolved)
	if !source && os.IsNotExist(err) {
		dir, dirErr := filepath.EvalSymlinks(filepath.Dir(resolved))
		if dirErr == nil && !fsx.Exists(resolved) {
			// An absent output may be created, but a dangling symlink may not.
			if _, statErr := os.Lstat(resolved); os.IsNotExist(statErr) {
				realPath, err = filepath.Join(dir, filepath.Base(resolved)), nil
			}
		}
	}
	if err != nil || !workspacetask.PathWithin(realPath, realRoot) {
		return "", errOutside
	}
	if source {
		info, err := os.Stat(realPath)
		if err != nil || !info.Mode().IsRegular() || filepath.Ext(realPath) != ".go" {
			return "", errOutside
		}
	}
	relative, err := filepath.Rel(realRoot, realPath)
	if err != nil {
		return "", errOutside
	}
	if strings.HasPrefix(relative, "@") || strings.HasPrefix(relative, "$") {
		// The shared editor reads these prefixes as data-directory aliases.
		relative = "." + string(filepath.Separator) + relative
	}
	return relative, nil
}
